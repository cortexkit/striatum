//! The runner ops of `routing/v1`: `route.account_for` and
//! `route.account_observe`.
//!
//! Calls require an attested effective runner or a current session scope whose
//! owner provides `agent-host/v1` in the daemon catalog. Neither a plugin name
//! nor a source in the body grants authority. Both ops use the account allocator
//! older ops serve Broca with; this module translates the v1 request into it
//! and its answer back.

use cortexkit_role_routing::account::{
    parse_account_for_request_serving, Account, AccountForAnswer, AccountForRequest, AccountMode,
    AccountPin, AccountReason, AccountReasonCode, Admission,
};
use cortexkit_role_routing::account_continue::{parse_continue_request, BILLING_EXHAUSTED};
use cortexkit_role_routing::cost::Cost;
use cortexkit_role_routing::describe::RoleDescribe;
use cortexkit_role_routing::errors::{
    AccountUnservableDetail, AccountUnservableReason, NoRouteReason, Refusal, RefusalCode,
    SpendingChoice,
};
use cortexkit_role_routing::limits::ResolvedLimits;
use cortexkit_role_routing::observe::{
    parse_account_observe_request_serving, AccountObserveAnswer, Observation,
};
use cortexkit_role_routing::service_tier::{check_chosen, ServiceTier};
use serde_json::{json, Value};
use striatum_store::{V1AdmissionWrite, V1Decision, V1Recorded};

use super::{
    account_ctx,
    budget::{Attempt, Question, Reached},
    now_ms, provider_refusal,
    resolved_limits::{project_model_limits, recorded_limits, AccountLimits},
    spending_choice, Caller, Deps,
};
use crate::account_refusal_log::{because, checking};
use crate::account_selection::{
    self, call_log::AccountCall, media_admission, saved_reset, OpReply, RequestDecision,
};
use crate::broca_credentials::{GATEWAY_KEYS, MEDIA_KEYS};
use crate::storage_answers::StoreFailure;

const MEDIA_OTHER_KEY: &str = "media_other_key";
mod other_key;
const NO_OTHER_KEY: &str = "no_other_key";
const STORED_NO_OTHER_KEY: &str = "_no_other_key";

/// A store or serialization failure inside `route.account_for`. The contract
/// has no `store_error` or `internal_error` for this op; a router that cannot
/// read or render its state cannot choose right now, which is the transient
/// `account_selection_unavailable`.
fn account_unavailable(message: impl Into<String>) -> Refusal {
    Refusal::new(RefusalCode::AccountSelectionUnavailable, message.into())
}

pub(super) fn store_unavailable(error: impl Into<StoreFailure>) -> Refusal {
    let failure: StoreFailure = error.into();
    failure.account_refusal(|failure| format!("route-state store: {failure}"))
}

/// A refusal of the shared account context, under the code that account
/// requests have for it.
fn context_unavailable(refusal: Refusal) -> Refusal {
    Refusal {
        code: RefusalCode::AccountSelectionUnavailable,
        ..refusal
    }
}

fn internal_unavailable(error: impl std::fmt::Display) -> Refusal {
    account_unavailable(error.to_string())
}

const FOR_MEMBERS: &[&str] = &[
    "card",
    "cost",
    "fork_of",
    "provider",
    "model",
    "affinity_model",
    "conversation_key",
    "admission_id",
    "mode",
    "expected_pin",
    "initial_input_bytes",
    "initial_input_estimated",
    "candidates",
    "requested_account",
    "warm_credential",
    "hold_wait_max_s",
    "decision_id",
    "other_key",
    "parent_conversation_key",
    "pool",
    "hold_ok",
    "request_input_tokens",
    "expected_cache_read_tokens",
    "run_id",
    "service_tier",
    "head_turn",
];

const OBSERVE_MEMBERS: &[&str] = &[
    "attempt_outcome",
    "decision_id",
    "retry_at_ms",
    "provider_code",
    "provider",
    "model",
    "status",
    "replacement",
    "event_id",
    "kind",
    "admission_id",
    "run_id",
    "served_account_id",
    "credential_id",
    "view_digest",
    "observed_at_ms",
    "upstream_origin",
    "headers",
    "limit_window",
    "resets_at_ms",
    "resets_at_source",
    "pool",
];

struct AccountCaller<'a> {
    module: &'a str,
    principal: String,
    session: Option<&'a crate::route_binding::ScopeAuthority>,
}

impl AccountCaller<'_> {
    fn admission_key(&self, id: &str) -> String {
        self.session.map_or_else(
            || id.to_owned(),
            |scope| scoped_admission_key(&scope.reference, id),
        )
    }

    // Scope the public admission replay record to the verified session owner
    // and reference so two sessions can reuse an admission id independently.
    fn recorded_principal(&self) -> String {
        self.session.map_or_else(
            || self.principal.clone(),
            |scope| session_recorded_principal(&scope.owner, &scope.reference),
        )
    }
}

fn session_recorded_principal(owner: &str, reference: &str) -> String {
    format!(
        "session:{}",
        serde_json::to_string(&(owner, reference)).unwrap()
    )
}

fn session_allocator_principal(owner: &str) -> String {
    format!("session-owner:{}", serde_json::to_string(owner).unwrap())
}

/// A saved continuation uses the allocator's key. Budget uses the recorded
/// principal and the public ID, keeping two sessions of one owner distinct.
pub(crate) fn recorded_admission_key(key: (String, String)) -> Option<(String, String)> {
    let Some(owner) = key.0.strip_prefix("session-owner:") else {
        return Some(key);
    };
    let (reference, id) = serde_json::from_str::<(String, String)>(&key.1).ok()?;
    // Older continuation records can have an unquoted owner.
    let decoded = serde_json::from_str::<String>(owner);
    Some((
        session_recorded_principal(decoded.as_deref().unwrap_or(owner), &reference),
        id,
    ))
}

pub(crate) fn allocator_principal(recorded: &str) -> std::borrow::Cow<'_, str> {
    recorded
        .strip_prefix("session:")
        .and_then(|pair| serde_json::from_str::<(String, String)>(pair).ok())
        .map_or_else(
            || recorded.into(),
            |(owner, _)| session_allocator_principal(&owner).into(),
        )
}

pub(crate) fn allocator_admission_identity<'a>(
    principal: &'a str,
    id: &'a str,
) -> Option<(std::borrow::Cow<'a, str>, std::borrow::Cow<'a, str>)> {
    let Some(scope) = principal.strip_prefix("session:") else {
        return Some((principal.into(), id.into()));
    };
    let (owner, reference) = serde_json::from_str::<(String, String)>(scope).ok()?;
    Some((
        session_allocator_principal(&owner).into(),
        scoped_admission_key(&reference, id).into(),
    ))
}

fn scoped_admission_key(reference: &str, id: &str) -> String {
    serde_json::to_string(&(reference, id)).unwrap()
}

/// A `session-owner:` principal uses a key that pairs the session reference
/// with the public admission id. For other principals the key is already the
/// public id, even if it happens to look like a pair.
pub(crate) fn sent_admission_id(principal: &str, key: String) -> String {
    if principal.starts_with("session-owner:") {
        if let Ok((_, id)) = serde_json::from_str::<(String, String)>(&key) {
            return id;
        }
    }
    key
}

/// The v1 row's principal carries the scope, whereas the allocator includes
/// it in the admission key. Reconstruct that key for the stored explanation.
pub(super) fn allocator_admission_key(
    row: &striatum_store::V1SelectionAdmission,
) -> Option<std::borrow::Cow<'_, str>> {
    allocator_admission_identity(&row.principal, &row.admission_id).map(|(_, key)| key)
}

/// The module behind `caller` when routing may give it runs: a runner in the
/// settings or enrolled by itself, a media provider or a module with
/// classifier models.
fn attested_runner<'a>(caller: &'a Caller, deps: &Deps<'_>) -> Option<&'a str> {
    checking("caller_check");
    if !caller.module_identity_is_current() {
        return None;
    }
    let module = caller.attested_module()?;
    let runners = deps
        .broca_credentials
        .lock()
        .map(|credentials| {
            super::runners::enrollment::policies(
                &super::operator_config(deps).v1_runners(),
                &credentials,
            )
        })
        .unwrap_or_else(|_| super::operator_config(deps).v1_runners());
    (runners.iter().any(|runner| runner.module == module)
        || super::consumers::is_media_provider(module)
        || deps
            .broca_credentials
            .lock()
            .is_ok_and(|credentials| credentials.classifier_models.contains_key(module)))
    .then_some(module)
}

/// The contract answers any caller that is not an attested runner module as
/// `account_not_authorized`. It has no other code for a caller that may not ask.
fn not_authorized(message: &str) -> Refusal {
    use crate::causes::{accounts, local_cause};
    accounts::attach(
        Refusal::new(RefusalCode::AccountNotAuthorized, message),
        local_cause(&accounts::CALLER_NOT_ALLOWED, []),
    )
}

/// The refusal for a caller that is no runner as far as routing knows. Runners
/// treat `account_not_authorized` as a lost sign-in and stop working, so only a
/// module that runs without declaring the role gets it. One that routing hasn't
/// read yet may be a runner: routing or the module has just started, or its
/// declaration can't be read. It is asked to come back.
fn no_runner(caller: &Caller, deps: &Deps<'_>, message: &str) -> Refusal {
    let unread = caller
        .attested_module()
        .filter(|_| caller.module_identity_is_current())
        .is_some_and(|module| {
            deps.broca_credentials
                .lock()
                .is_ok_and(|credentials| !credentials.modules_without_runner.contains(module))
        });
    if !unread {
        return not_authorized(message);
    }
    Refusal::with(
        RefusalCode::AccountSelectionUnavailable,
        "Routing hasn't read yet whether this module runs models; retry shortly.",
        &json!({
            "code": "account_selection_unavailable",
            "cause": "runner_declaration_not_read",
            "retry_after_s": 3,
            "retry_after_ms": 3000,
            "decision_id": null,
            "exclusions": [],
        }),
    )
}

/// Who may send the account requests that name no session owner. A runner that
/// routing knows passes even while its declaration is missing; the handler
/// answers such a gap as temporary.
pub(crate) fn require_runner(caller: &Caller, deps: &Deps<'_>) -> Result<(), Refusal> {
    let known = || {
        caller
            .attested_module()
            .filter(|_| caller.module_identity_is_current())
            .is_some_and(|module| {
                let settings = super::operator_config(deps).v1_runners();
                deps.broca_credentials.lock().is_ok_and(|credentials| {
                    super::runners::enrollment::known(module, &settings, &credentials)
                })
            })
    };
    if attested_runner(caller, deps).is_some() || known() {
        return Ok(());
    }
    Err(no_runner(
        caller,
        deps,
        "this account operation requires an effective runner",
    ))
}

/// Session ids are scoped under their owner, not the relay's principal. The
/// allocator hashes the stamped conversation ref within that namespace, so a
/// child can look up its parent's reported use without sharing admission ids.
fn account_caller<'a>(caller: &'a Caller, deps: &Deps<'_>) -> Result<AccountCaller<'a>, Refusal> {
    if let Some(module) = attested_runner(caller, deps) {
        return Ok(AccountCaller {
            module,
            principal: caller.principal.clone(),
            session: None,
        });
    }
    // A run can be bound under a head, but cannot act for the head session.
    if let Some(scope) = caller.scope_authority.as_ref().filter(|scope| {
        caller.module_identity_is_current()
            && scope.kind == subc_protocol::scope::ScopeKind::Head
            && scope.run_id.is_none()
            && scope
                .owner
                .strip_prefix("reserved:")
                .is_some_and(super::consumers::provides_agent_host)
    }) {
        return Ok(AccountCaller {
            module: scope.owner.strip_prefix("reserved:").unwrap(),
            principal: session_allocator_principal(&scope.owner),
            session: Some(scope),
        });
    }
    Err(no_runner(
        caller,
        deps,
        "account operations require an effective runner or a current agent-host session scope",
    ))
}

pub(super) fn admission_runner(caller: &Caller, deps: &Deps<'_>) -> Option<String> {
    account_caller(caller, deps)
        .ok()
        .map(|authority| authority.module.to_owned())
}

/// Whether two names can stand for the same provider or model. For a model this
/// is only a first check: two models of a provider can differ in case alone,
/// and only the catalog tells them apart.
pub(super) fn same_name(left: &str, right: &str) -> bool {
    left.trim().eq_ignore_ascii_case(right.trim())
}

/// Observation requests omit the provider. Resolve it only for a slow log,
/// using the caller's recorded principal and admission key, as admission does.
pub(super) fn slow_call_provider(
    operation: &str,
    params: &Value,
    caller: &Caller,
    deps: &Deps<'_>,
) -> String {
    if let Some(provider) = params["provider"]
        .as_str()
        .filter(|_| operation == "route.account_for")
    {
        return provider.to_owned();
    }
    if let Some(id) = params["decision_id"].as_str() {
        if let Ok(Some(decision)) = deps.store.v1_decision(id) {
            return decision.provider;
        }
    }
    if let (Some(id), Ok(authority)) = (
        params["admission_id"].as_str(),
        account_caller(caller, deps),
    ) {
        if let Ok(Some(admission)) = deps.store.v1_admission(
            &authority.recorded_principal(),
            &authority.admission_key(id),
        ) {
            if let Some(body) = granted_admission_body(&admission) {
                if let Some(provider) = body["provider"].as_str() {
                    return provider.to_owned();
                }
            }
        }
    }
    "unavailable".into()
}

#[cfg(test)]
pub(super) fn account_for(
    params: &Value,
    caller: &Caller,
    deps: &Deps<'_>,
) -> Result<Value, Refusal> {
    let (params, choice) = spending_choice::separate(params);
    let params = params.as_ref();
    let decision = RequestDecision::of_request("route.account_for", params, deps.store);
    let authority = account_caller(caller, deps).ok();
    let selection = authority
        .as_ref()
        .and_then(|authority| limits_selection(params, caller, authority, &decision));
    let limits = AccountLimits::new(super::operator_config(deps), None, caller);
    account_for_pass(
        params, caller, deps, None, &limits, selection, &decision, choice, None,
    )
}

pub(super) async fn account_for_with_budget(
    params: &Value,
    caller: &Caller,
    deps: &Deps<'_>,
    decision: &RequestDecision,
) -> Result<Value, Refusal> {
    let log_params = params;
    let report = std::sync::OnceLock::new();
    let (params, choice) = spending_choice::separate(params);
    let mut current = deps.under(deps.settings.clone());
    let mut reached = None;
    loop {
        let attempt = account_for_under(
            &params,
            caller,
            &current,
            decision,
            reached.take(),
            choice,
            &report,
        )
        .await;
        match attempt {
            Attempt::Answered(answer) => {
                let call = report.get_or_init(|| {
                    let selection =
                        account_caller(caller, &current)
                            .ok()
                            .as_ref()
                            .and_then(|authority| {
                                limits_selection(&params, caller, authority, decision)
                            });
                    account_call(&params, caller, &current, selection)
                });
                finish_account_call(call, log_params, &current, &answer);
                return answer;
            }
            Attempt::SettingsChanged { settings, verdict } => {
                current = deps.under(settings);
                reached = Some(verdict);
            }
        }
    }
}

/// Say so when a missing login may be one that routing isn't allowed to see.
/// A company gateway is known only by its key, so without that permission its
/// provider looks like a name that nobody knows.
fn name_withheld_keys(refusal: Refusal, deps: &Deps<'_>) -> Refusal {
    let unknown_provider = refusal.code == RefusalCode::InvalidRequest
        && refusal
            .detail
            .get("field")
            .is_some_and(|field| field == "provider");
    let no_login =
        refusal.code == RefusalCode::AuthRequired && !refusal.detail.contains_key("cause");
    if !unknown_provider && !no_login {
        return refusal;
    }
    let withheld = deps
        .broca_credentials
        .lock()
        .map(|credentials| credentials.withheld_chat_groups())
        .unwrap_or_default();
    if withheld.is_empty() || unknown_provider && !withheld.contains(&GATEWAY_KEYS) {
        return refusal;
    }
    keys_withheld(&refusal.message, &withheld)
}

fn keys_withheld(what: &str, groups: &[&str]) -> Refusal {
    let mut refusal = Refusal::with(
        RefusalCode::AuthRequired,
        format!(
            "{what} Routing may not list the vault's keys of the group {}, so it can't tell whether a fitting one is there. A person can allow it on the permissions page.",
            groups.join(" and ")
        ),
        &json!({"cause": "keys_withheld", "categories": groups}),
    );
    let entries = groups
        .iter()
        .filter_map(|category| crate::causes::common::keys_withheld(category));
    crate::causes::attach_to_fields(
        &mut refusal.detail,
        crate::causes::merge(entries, None).as_ref(),
    );
    refusal
}

fn check_other_key_group(params: &Value, capabilities: &[&str]) -> Result<(), Refusal> {
    if params.get("other_key").is_some()
        && !capabilities.contains(&MEDIA_OTHER_KEY)
        && !capabilities.contains(&other_key::GROUP)
    {
        return Err(Refusal::invalid_request(
            "other_key",
            "Routing does not serve the media_other_key capability",
        ));
    }
    Ok(())
}

fn parse_admission_request(
    params: &Value,
    capabilities: &[&str],
) -> Result<AccountForRequest, Refusal> {
    account_selection::admission::first_step::refuse_with_other_key(params, capabilities)?;
    check_other_key_group(params, capabilities)?;
    account_selection::admission::cost::check_member(params, capabilities)?;
    super::refuse_unknown_members(params, FOR_MEMBERS)?;
    super::shapes::closed(params, "other_key", &["admission_id", "limited_keys"])?;
    super::shapes::closed(params, "expected_pin", &["id", "generation"])?;
    super::shapes::closed(
        params,
        "requested_account",
        &["account_id", "credential_id"],
    )?;
    super::shapes::closed(params, "candidates", &["view_digest", "accounts"])?;
    super::shapes::closed_array(
        &params["candidates"],
        "accounts",
        &["account_id", "credential_id"],
    )
    .map_err(|mut refusal| {
        if let Some(field) = refusal.detail.get("field").and_then(Value::as_str) {
            let field = format!("candidates.{field}");
            refusal.detail.insert("field".into(), json!(field));
        }
        refusal
    })?;
    checking("account_for_parse");
    let request = parse_account_for_request_serving(params, capabilities)?;
    if params.get("other_key").is_some() {
        if request.other_key.is_none() {
            return Err(Refusal::invalid_request(
                "other_key",
                "Send an other_key object",
            ));
        }
        if request.mode() != AccountMode::Admit
            || params.get("fork_of").is_some()
            || params.get("expected_pin").is_some()
        {
            return Err(Refusal::invalid_request(
                "other_key",
                "An other_key request must use admit mode without fork_of or expected_pin",
            ));
        }
    }
    Ok(request)
}

pub(crate) fn early_shape_is_valid(params: &Value) -> bool {
    // Continuation validation needs the live descriptor, which early refusals
    // do not have. Keep the existing reply unchanged.
    if params["mode"] == "continue" {
        return false;
    }
    let (params, _) = spending_choice::separate(params);
    let params = params.as_ref();
    if params.get("caller").is_some() && params.get("other_key").is_none() {
        return account_selection::admission::parse_account_for(params).is_ok();
    }
    if validate_fork_shape(params).is_err() {
        return false;
    }
    parse_admission_request(params, &super::describe::capabilities()).is_ok_and(|request| {
        // Check the legacy extensions with the same decoder as admission.
        account_selection::admission::AccountForParams::from_v1(
            &request,
            request.admission_id.clone(),
            String::new(),
            request
                .hold_wait_max_s
                .unwrap_or(account_selection::DEFAULT_HOLD_WAIT_S),
            params,
        )
        .is_ok()
    })
}

/// One attempt under the settings of `deps`. `reached` is the spending answer
/// of an attempt under settings that were replaced meanwhile.
#[inline(never)]
fn account_for_under<'a>(
    params: &'a Value,
    caller: &'a Caller,
    deps: &'a Deps<'_>,
    decision: &'a RequestDecision,
    reached: Option<Box<Reached>>,
    choice: Option<&'a Value>,
    report: &'a std::sync::OnceLock<AccountCall>,
) -> std::pin::Pin<Box<impl std::future::Future<Output = Attempt<Result<Value, Refusal>>> + 'a>> {
    // Build the future in a separate frame so the temporary stack copy is
    // gone by the time polling enters the allocator.
    Box::pin(account_for_under_inner(
        params, caller, deps, decision, reached, choice, report,
    ))
}

async fn account_for_under_inner(
    params: &Value,
    caller: &Caller,
    deps: &Deps<'_>,
    decision: &RequestDecision,
    reached: Option<Box<Reached>>,
    choice: Option<&Value>,
    report: &std::sync::OnceLock<AccountCall>,
) -> Attempt<Result<Value, Refusal>> {
    let authority = account_caller(caller, deps).ok();
    let linked = other_key::enabled(params, caller, deps)
        && authority.as_ref().is_some_and(|authority| {
            authority.session.is_none() && !super::consumers::is_media_provider(authority.module)
        });
    let budget = if linked {
        super::budget::Budget::for_linked(deps.broca_credentials)
    } else if params.get("other_key").is_some()
        || authority
            .as_ref()
            .is_some_and(|authority| super::consumers::is_media_provider(authority.module))
    {
        None
    } else {
        let budget = if choice.is_some() {
            super::budget::Budget::for_choice(deps.broca_credentials, deps.store)
        } else {
            super::budget::Budget::for_account(deps.broca_credentials, deps.store)
        };
        budget.or_else(|| {
            let original = (
                authority.as_ref()?.recorded_principal(),
                params["admission_id"].as_str()?.to_owned(),
            );
            super::budget::Budget::for_stored_key_search(
                deps.broca_credentials,
                deps.store,
                &original,
            )
        })
    };
    let continuation = params["mode"] == "continue";
    let selection = authority
        .as_ref()
        .and_then(|authority| limits_selection(params, caller, authority, decision));
    // The selection ledger keeps the project the daemon stamped on the select
    // call, never a project named in the request. An unscoped runner can
    // inherit that project's rules.
    let project = authority
        .as_ref()
        .and(caller.stamped_project())
        .or_else(|| selection.and_then(|selection| selection.project_id.as_deref()));
    let scoped = project_model_limits(deps.settings.path(), project).await;
    let limits = AccountLimits::new(super::operator_config(deps), scoped.clone(), caller);
    // Let the handler report validation errors after its access checks.
    let parsed_choice = spending_choice::parse(choice, caller);
    let Ok(echo) = parsed_choice else {
        return Attempt::Answered(account_for_pass(
            params,
            caller,
            deps,
            None,
            &limits,
            selection,
            decision,
            choice,
            Some(report),
        ));
    };
    if let (Some((budget, connected)), Some(authority), Some(id)) =
        (&budget, authority, params["admission_id"].as_str())
    {
        let selection_id = params["selection_id"].as_str().filter(|_| continuation);
        if (continuation && selection_id.is_some())
            || (!continuation && super::budget::asks_before_answering(params))
        {
            let original = (authority.recorded_principal(), id.to_owned());
            let surface = if continuation {
                super::budget::Surface::Continuation
            } else {
                super::budget::Surface::RoutingV1
            };
            // Matching an unanswered question only needs the parsed continuation request.
            // The allocator still checks the full request, authority and live run.
            let continuation_question = selection_id.and_then(|_| {
                let describe = super::describe::capabilities()
                    .iter()
                    .fold(RoleDescribe::new(vec![], true), |describe, capability| {
                        describe.with_capability(*capability)
                    });
                parse_continue_request(params, &describe).ok()
            });
            return budget
                .admit(
                    Question {
                        renewal: params["mode"] == "renew",
                        connected: *connected,
                        store: deps.store,
                        credentials: deps.broca_credentials,
                        surface,
                        original,
                        selection: selection_id,
                        on_pin: continuation
                            || matches!(params["mode"].as_str(), Some("renew" | "reassign")),
                        continuation_question: continuation_question.as_ref(),
                        params,
                        caller,
                        card: requested_card(params)
                            .or_else(|| purchased_credit_card(deps, selection)),
                        settings: &deps.settings,
                        choice: echo.as_ref(),
                    },
                    reached,
                    |settings, pass| {
                        let current = deps.under(settings.clone());
                        let limits = AccountLimits::new(
                            super::operator_config(&current),
                            scoped.clone(),
                            caller,
                        );
                        account_for_pass(
                            params,
                            caller,
                            &current,
                            Some(pass),
                            &limits,
                            selection,
                            decision,
                            choice,
                            Some(report),
                        )
                    },
                )
                .await;
        }
    }
    if reached.as_deref().is_some_and(Reached::searching_keys) {
        // A different key needs its own spending check even if the Spending Tracker
        // disappears between the first refusal and the next allocation pass.
        return Attempt::Answered(Err(super::budget::key_search::unavailable(caller)));
    }
    if let (Some((budget, _)), Some(reached)) = (&budget, reached) {
        // The new settings refuse this caller before any spending question, so
        // nothing uses the answer that it already has.
        if let Err(refusal) = budget.abandon(deps.store, *reached, caller).await {
            return Attempt::Answered(Err(refusal));
        }
    }
    Attempt::Answered(account_for_pass(
        params,
        caller,
        deps,
        None,
        &limits,
        selection,
        decision,
        choice,
        Some(report),
    ))
}

/// Leave out the keys whose bought credit the settings keep from this request.
/// A request without a decision names no task, so no list can allow it.
fn withhold_credit(
    ctx: &mut account_selection::Ctx<'_>,
    deps: &Deps<'_>,
    model: &str,
    consumer: Option<&str>,
) {
    let Some(classes) = &mut ctx.classes else {
        return;
    };
    let config = super::operator_config(deps);
    apply_credit_policy(classes, &config, model, consumer);
}

fn apply_credit_policy(
    classes: &mut account_selection::ClassContext,
    config: &crate::config_overrides::LiveConfig,
    model: &str,
    consumer: Option<&str>,
) {
    if !config.limits_any_purchased_credit() {
        return;
    }
    classes.withhold_credit(model, |provider| {
        config.limits_purchased_credit(provider)
            && !consumer.is_some_and(|consumer| config.purchased_credit_for(provider, consumer))
    });
}

/// A short task has no waiting caller to use an approval. The plain request
/// and the one with `params.caller` both validate `card` before asking.
pub(crate) fn requested_card(params: &Value) -> Option<cortexkit_role_budget::CardPolicy> {
    (params["card"] == "never").then_some(cortexkit_role_budget::CardPolicy::Never)
}

/// A run of a task that the operator listed in `purchased_credit_for` spends
/// bought API credit under a hard cap: the Spending Tracker refuses at
/// the limit instead of opening an approval card. Every other admission sends
/// no card policy, so its verdict request is unchanged.
///
/// The pin is not checked again here, although the kept decision says who named
/// its model: route.select applies the allowance only to a listed consumer's
/// request that pins this provider's route. A verdict is asked only for a
/// pay-per-use login (see `Pass::check`), so this covers exactly the listed
/// consumer's paid runs on that provider.
fn purchased_credit_card(
    deps: &Deps<'_>,
    selection: Option<&V1Decision>,
) -> Option<cortexkit_role_budget::CardPolicy> {
    let selection = selection?;
    super::operator_config(deps)
        .purchased_credit_for(&selection.provider, &selection.consumer)
        .then_some(cortexkit_role_budget::CardPolicy::Never)
}

/// The selection whose limits hold for the request. A failed read leaves them
/// out here and refuses the request at its binding check, which comes after the
/// replay and the caller check.
fn limits_selection<'a>(
    params: &Value,
    caller: &Caller,
    authority: &AccountCaller<'_>,
    decision: &'a RequestDecision,
) -> Option<&'a V1Decision> {
    let selection = decision.binding()?;
    if params["mode"] == "continue" {
        // Continue has no model in the request. The allocator rechecks the
        // selection against the running admission before it can make an offer.
        (selection.runner_module == authority.module).then_some(selection)
    } else {
        (caller.attested_module() == Some(selection.runner_module.as_str())
            && params["provider"]
                .as_str()
                .is_some_and(|provider| same_name(provider, &selection.provider))
            && params["model"]
                .as_str()
                .is_some_and(|model| same_name(model, &selection.model)))
        .then_some(selection)
    }
}

fn account_call(
    params: &Value,
    caller: &Caller,
    deps: &Deps<'_>,
    selection: Option<&V1Decision>,
) -> AccountCall {
    let runner = account_caller(caller, deps)
        .ok()
        .filter(|authority| authority.session.is_none());
    // Runner authorization takes precedence, but does not erase the route's
    // session scope: calls in head scope commonly arrive through runner modules.
    // A run inside a head session is not a head turn.
    let scope_head = caller.scope_authority.as_ref().is_some_and(|scope| {
        scope.kind == subc_protocol::scope::ScopeKind::Head && scope.run_id.is_none()
    });
    let head_call_source = if scope_head {
        Some("scope")
    } else if caller.binding_is_current() {
        deps.broca_credentials.lock().ok().and_then(|credentials| {
            account_selection::call_log::AccountCall::head_turn_source(
                params,
                &caller.principal,
                &super::operator_config(deps),
                &credentials,
            )
        })
    } else {
        None
    };
    AccountCall::routing(
        caller,
        runner.as_ref().map(|authority| authority.module),
        head_call_source,
        selection,
    )
}

fn finish_account_call(
    call: &AccountCall,
    params: &Value,
    deps: &Deps<'_>,
    reply: &Result<Value, Refusal>,
) {
    let log = deps
        .broca_credentials
        .lock()
        .ok()
        .map(|creds| creds.account_call_log.clone());
    call.log_routing(params, log.as_deref(), reply);
}

#[allow(clippy::too_many_arguments)]
#[inline(never)]
pub(super) fn account_for_pass(
    params: &Value,
    caller: &Caller,
    deps: &Deps<'_>,
    budget: Option<super::budget::Pass>,
    limits: &AccountLimits,
    selection: Option<&V1Decision>,
    decision: &RequestDecision,
    choice: Option<&Value>,
    report: Option<&std::sync::OnceLock<AccountCall>>,
) -> Result<Value, Refusal> {
    let call = account_call(params, caller, deps, selection);
    if let Some(report) = report {
        report.get_or_init(|| call.clone());
    }
    let budget_trace = budget.clone();
    let reply = crate::account_refusal_log::record_if(
        "route.account_for",
        &caller.principal,
        params,
        || {
            account_for_inner(
                params, caller, deps, &call, budget, limits, selection, decision, choice,
            )
        },
        || !budget_trace.as_ref().is_some_and(|pass| pass.rolled_back()),
    );
    if report.is_none() {
        finish_account_call(&call, params, deps, &reply);
    }
    call.finish();
    reply
}

fn validate_fork_shape(params: &Value) -> Result<(), Refusal> {
    if params.get("fork_of").is_some_and(|fork| !fork.is_null())
        && [
            "requested_account",
            "warm_credential",
            "parent_conversation_key",
            "candidates",
        ]
        .iter()
        .any(|field| params.get(*field).is_some_and(|value| !value.is_null()))
    {
        return Err(Refusal::invalid_request(
            "fork_of",
            "fork_of cannot be combined with account placement hints",
        ));
    }
    if params.get("fork_of").is_some()
        && params["mode"].as_str().is_some_and(|mode| mode != "admit")
    {
        return Err(Refusal::invalid_request(
            "fork_of",
            "fork_of is valid only in admit mode",
        ));
    }
    Ok(())
}

#[allow(clippy::too_many_arguments)]
#[inline(never)]
fn account_for_inner(
    params: &Value,
    caller: &Caller,
    deps: &Deps<'_>,
    call: &account_selection::call_log::AccountCall,
    budget: Option<super::budget::Pass>,
    limits: &AccountLimits,
    selection: Option<&V1Decision>,
    named: &RequestDecision,
    choice: Option<&Value>,
) -> Result<Value, Refusal> {
    let mut capabilities = super::describe::capabilities();
    let other_key = params.get("other_key").is_some();
    let linked_enabled = other_key::enabled(params, caller, deps);
    if other_key
        && caller
            .attested_module()
            .is_some_and(super::consumers::is_media_provider)
    {
        // The runner's group does not handle requests from media providers.
        capabilities
            .to_mut()
            .retain(|group| *group != other_key::GROUP);
    } else if linked_enabled && !capabilities.contains(&other_key::GROUP) {
        capabilities.to_mut().push(other_key::GROUP);
    }
    check_other_key_group(params, &capabilities)?;
    // Keep the existing authorization order for ordinary requests. For
    // other_key, validate the shape before checking who can use the group.
    let authority = if other_key {
        None
    } else {
        Some(account_caller(caller, deps)?)
    };
    if authority.is_some() {
        account_selection::admission::cost::check_member(params, &capabilities)?;
    }
    validate_fork_shape(params)?;
    if params["mode"] == "continue" {
        account_selection::admission::first_step::refuse_on_continuation(params, &capabilities)?;
        let authority = authority.map_or_else(|| account_caller(caller, deps), Ok)?;
        if super::consumers::is_media_provider(authority.module) {
            return Err(Refusal::invalid_request(
                "mode",
                "Media engine jobs don't continue an earlier admission. Admit each job with its own engine decision (mode admit).",
            ));
        }
        let choice = spending_choice::parse(choice, caller)?;
        return continue_account(
            params, caller, &authority, deps, call, budget, limits, selection, named, choice,
        );
    }
    checking("account_for_shape");
    if !other_key
        && authority
            .as_ref()
            .is_some_and(|authority| super::consumers::is_media_provider(authority.module))
    {
        if params.get("cost").is_some() {
            return Err(Refusal::invalid_request(
                "cost",
                "cost is only served for language models",
            ));
        }
    }
    let mut request = parse_admission_request(params, &capabilities)?;
    let authority = authority.map_or_else(|| account_caller(caller, deps), Ok)?;
    let media_caller = super::consumers::is_media_provider(authority.module);
    let media_renewal =
        media_caller && authority.session.is_none() && request.mode == Some(AccountMode::Renew);
    let linked = linked_enabled && !media_caller && authority.session.is_none();
    if other_key && !linked && (!media_caller || authority.session.is_some()) {
        let message = if authority.session.is_none() {
            "other_key requires account_for_other_key"
        } else {
            "Only the attested media provider can ask for another key for a media job"
        };
        return Err(Refusal::invalid_request("other_key", message));
    }
    // The shared parser has already named any invalid combination with a
    // decision or mode. An unbound request with both members can also parse,
    // but no media request can use the language-model cost rule.
    if media_caller && params.get("cost").is_some() {
        return Err(Refusal::invalid_request(
            "cost",
            "cost is only served for language models",
        ));
    }
    if media_caller
        && !super::consumers::media_pair(authority.module, &request.provider, &request.model)
    {
        return Err(super::provider_refusal(
            "account_not_authorized",
            "This provider and model aren't a remote engine your module declared in its verified media slot, so routing won't choose an account for it.",
        ));
    }
    if media_caller && choice.is_some() {
        return Err(Refusal::invalid_request(
            "choice",
            "Media providers do not use routing spending choices",
        ));
    }
    let choice = spending_choice::parse(choice, caller)?;
    if let Some(scope) = authority.session {
        request.conversation_key = scope.reference.clone();
    }
    let principal = authority.recorded_principal();
    let hold_wait_max_s = request
        .hold_wait_max_s
        .unwrap_or(account_selection::DEFAULT_HOLD_WAIT_S);
    let allocator_id = authority.admission_key(&request.admission_id);
    let mut parsed = account_selection::admission::AccountForParams::from_v1(
        &request,
        allocator_id.clone(),
        authority.module.to_owned(),
        hold_wait_max_s,
        params,
    )
    .map_err(op_refusal)?;
    parsed.scope_fork_parent(|id| authority.admission_key(id));
    let plain = media_caller
        || linked
        || (request.mode().as_str() == "admit"
            && request.cost.is_none()
            && request.decision_id.is_none()
            && request.expected_pin.is_none()
            && !parsed.has_derived_cost_source());
    let read_replay = || {
        let open = if plain || deps.store.is_private_account_copy() {
            None
        } else {
            crate::account_state::open_preflight_replay(
                deps.store,
                &authority.principal,
                &allocator_id,
                now_ms() as i64,
            )
            .map_err(store_unavailable)?
        };
        if plain || open.is_some() {
            let (pin_id, cost_fact) = open.map_or((None, None), |replay| {
                (Some(replay.row.pin_id), replay.row.replay_cost_fact)
            });
            return deps
                .store
                .v1_admission(&principal, &request.admission_id)
                .map(|first| {
                    first.map(|recorded| striatum_store::V1AdmissionReplay {
                        recorded,
                        pin_id,
                        cost_fact,
                    })
                })
                .map_err(store_unavailable);
        }
        deps.store
            .v1_admission_replay(
                &principal,
                &request.admission_id,
                &authority.principal,
                &allocator_id,
            )
            .map_err(store_unavailable)
    };
    // The whole body with defaults applied: two bodies that differ only in a
    // member left out versus sent with its default are the same admission.
    let body_json = serde_json::to_string(&request.normalized()).map_err(internal_unavailable)?;
    checking("admission_replay");
    let at_dispatch = budget
        .as_ref()
        .is_some_and(super::budget::Pass::at_choice_dispatch);
    let replay = |first: striatum_store::V1AdmissionReplay| {
        if media_caller || linked {
            // Media grants have no cost proof or continuation to project.
            // Even a missing decision cannot invalidate an exact stored answer.
            standing_answer(first.recorded, &body_json)
        } else {
            replay_admission(first, &body_json, &request, &authority, deps, named, plain)
        }
    };
    if !at_dispatch {
        if let Some(first) = read_replay()? {
            if let Some(pass) = budget.as_ref().filter(|pass| pass.is_choice_commit()) {
                pass.mark_replay();
            }
            return replay(first);
        }
    }
    if let Some(refusal) = budget
        .as_ref()
        .and_then(|pass| pass.admission_body(&body_json))
    {
        return Err(refusal);
    }
    if let Some(refusal) = budget.as_ref().and_then(|pass| pass.retry_approval()) {
        return Err(refusal);
    }
    if linked {
        other_key::bind_source(deps, &authority, &request, &parsed, call, budget.as_ref())?;
    }
    #[cfg(test)]
    account_selection::admission::run_after_roster_hook(&format!(
        "v1-replay-checked:{}",
        request.admission_id
    ));
    // Every refusal from here on was decided without the admission record: an
    // identical request may have committed this admission id since the check
    // above. Look again before refusing, and answer as that admission did.
    let derived_cost =
        std::cell::OnceCell::<account_selection::admission::cost::DerivedCostSlot>::new();
    let attempt = |opened: saved_reset::Opened,
                   examine: Option<&mut saved_reset::Next>|
     -> Result<Option<Value>, Refusal> {
        let request = request.clone();
        let principal = principal.clone();
        let body_json = body_json.clone();
        let mut hold_wait_max_s = hold_wait_max_s;
        let mut bound_tier = None;
        let mut consumer = None;
        let mut bound_model = None;
        let mut engine_decision = false;
        let keyless;
        let mut kind = media_admission::DecisionKind::Unbound;
        let mut decision_expires_at = None;
        if linked {
            keyless = false;
        } else if let Some(decision_id) = &request.decision_id {
            checking("decision_binding");
            // Honoured only from the runner the decision named, for the model it
            // named; anything else is refused as if the decision never existed.
            let decision = named
                .get()
                .map_err(store_unavailable)?
                .and_then(|decision| Some((decision.binding()?, decision.facts())));
            engine_decision = decision.is_some_and(|(_, facts)| facts.is_engine());
            let Some((decision, facts)) = decision.filter(|(decision, _)| {
                let pair_matches = if other_key {
                    // The declared remote pair and the engine binding both use
                    // exact names; different declared engines can differ by case.
                    decision.provider == request.provider && decision.model == request.model
                } else {
                    same_name(&decision.provider, &request.provider)
                        && same_name(&decision.model, &request.model)
                };
                caller.attested_module() == Some(decision.runner_module.as_str())
                    && pair_matches
                    && (other_key
                        || media_renewal
                        || !engine_decision
                        || super::engines::now(deps) < decision.expires_at_ms as u64)
            }) else {
                return Err(because("unknown_decision", Refusal::unknown_decision()));
            };
            kind = if facts
                .engine_work()
                .is_some_and(|work| super::engines::MEDIA_KINDS.contains(&work))
            {
                media_admission::DecisionKind::Media
            } else {
                media_admission::DecisionKind::Other
            };
            if media_renewal && engine_decision {
                let offset = super::engines::now(deps).saturating_sub(super::now_ms());
                decision_expires_at = Some(decision.expires_at_ms.saturating_sub(offset as i64));
            }
            if other_key && kind != media_admission::DecisionKind::Media {
                return Err(Refusal::invalid_request(
                    "other_key",
                    "An other_key request needs a media decision for this engine",
                ));
            }
            if media_caller && facts.cost_restriction.is_some() {
                return Err(Refusal::invalid_request(
                    "decision_id",
                    "Media jobs cannot use a covered-only decision",
                ));
            }
            consumer = Some(decision.consumer.clone());
            bound_model = Some(decision.model.clone());
            bound_tier = facts.service_tier.as_ref().map(|bound| bound.tier.clone());
            if !other_key
                && bound_tier.as_deref().is_some_and(|tier| {
                    !check_chosen(
                        request.service_tier.or_else(|| ServiceTier::parse(tier)),
                        Some(tier),
                    )
                })
            {
                checking("bound_service_tier");
                let message = "A request bound to an earlier routing decision keeps that decision's service tier. Send the same tier, or ask routing for a new decision to change it.";
                // The stored tier, not the caller's request, is invalid.
                if bound_tier.as_deref().and_then(ServiceTier::parse).is_none() {
                    return Err(Refusal::account_unservable(
                        AccountUnservableReason::StoredStateInvalid,
                        vec![],
                        vec![],
                    ));
                }
                return Err(Refusal::with(
                    RefusalCode::InvalidRequest,
                    message,
                    &json!({
                        "field": "service_tier",
                        "decision_id": decision_id,
                        "requested_service_tier": request.service_tier,
                        "bound_service_tier": bound_tier,
                    }),
                ));
            }
            keyless = !other_key && facts.login_not_required;
            if let Some(cap) = facts.hold_wait_max_s {
                hold_wait_max_s = hold_wait_max_s.min(cap);
            }
        } else if other_key {
            return Err(Refusal::invalid_request(
                "other_key",
                "An other_key request needs the media job's decision_id",
            ));
        } else {
            keyless = !media_caller
                && super::runners::unbound_route_is_keyless(
                    deps,
                    authority.module,
                    &request.provider,
                    &request.model,
                );
        }

        let mut parsed = parsed.clone();
        parsed.set_hold_wait_max_s(hold_wait_max_s);
        parsed.call = Some(call.clone());
        parsed.budget = budget.clone().filter(|_| !media_caller);
        parsed.opened = opened;
        if !linked {
            parsed.set_named_decision(named);
        }
        parsed.track_derived_cost(|| derived_cost.get_or_init(Default::default).clone());
        parsed.recover_derived_cost();
        if keyless && !parsed.has_derived_cost_source() {
            return Err(if request.cost.is_some() {
                Refusal::account_unservable(
                    AccountUnservableReason::NoneWithoutExtraCost,
                    vec![],
                    vec![],
                )
            } else {
                login_not_required()
            });
        }
        parsed.keyless = keyless;
        parsed.media = media_caller.then(|| {
            let mut media = media_admission::Request::new(&request, kind, bound_tier.as_deref());
            media.decision_expires_at = decision_expires_at;
            media
        });
        let record =
            |request: AccountForRequest, consumer, first_catalog_pending| AdmissionRecord {
                #[cfg(test)]
                answer_mutation: FINISH_ANSWERS.lock().unwrap().remove(&request.admission_id),
                principal,
                media_caller,
                request,
                body_json,
                bound_tier,
                first_catalog_pending,
                limits: limits.clone(),
                consumer,
                plain_replay: plain,
            };
        let config = super::operator_config(deps);
        let flags = config.account_flags();
        let policy = config.allocator_policy(&request.provider);
        if other_key && media_caller {
            if !flags.enabled {
                return Err(Refusal::new(
                    RefusalCode::parse(account_selection::DISABLED_CODE),
                    "route.account_for is not served: account selection is disabled in routing policy",
                ));
            }
            let search = media_search_context(
                deps,
                config,
                flags,
                &policy,
                &request,
                params,
                consumer.as_deref(),
                &parsed,
            );
            return search_other_key(
                deps,
                &authority,
                record(request, consumer, false),
                parsed,
                search,
            )
            .map(Some);
        }
        // A store failure while building the shared context is reported by
        // `account_for` as transient unavailability, which callers retry,
        // rather than as a `store_error` refusal.
        let route_refusal = |refusal| {
            // A vault or context failure can prevent allocation altogether.
            // Even then, validate the expired decision against the live grant
            // in the account writer, where pin ownership and deadlines agree.
            decision_expires_at
                .and_then(|deadline| {
                    media_admission::check_renewal_before_refusing(
                        deps.store,
                        &authority.principal,
                        parsed.clone(),
                        Some(deadline),
                    )
                })
                .map_or(refusal, op_refusal)
        };
        checking("account_context");
        if flags.enabled
            && !crate::broca_credentials::wait_for_first_listing(deps.broca_credentials)
        {
            return Err(route_refusal(op_refusal(
                crate::broca_credentials::listing_not_ready(params, true),
            )));
        }
        // Sample readiness before taking the facts view. Otherwise a request
        // could pair old, empty facts with readiness from the just-applied catalog.
        let first_catalog_pending = deps
            .broca_credentials
            .lock()
            .is_ok_and(|credentials| credentials.awaiting_first_catalog());
        let mut ctx = super::account_ctx_for(deps, flags, &policy, choice.is_some())
            .map_err(|error| route_refusal(context_unavailable(error)))?;
        withhold_credit(&mut ctx, deps, &request.model, consumer.as_deref());
        if let (Some(bound), Some(classes)) = (&bound_model, &ctx.classes) {
            let provider = account_selection::normalize(&request.provider);
            if classes.are_distinct_models(&provider, bound, &request.model) {
                checking("decision_binding");
                return Err(because("unknown_decision", Refusal::unknown_decision()));
            }
        }
        if engine_decision || media_caller {
            let check_listing = || {
                let credentials = deps.broca_credentials.lock().map_err(store_unavailable)?;
                if credentials.withheld_groups().contains(&MEDIA_KEYS) {
                    return Err(keys_withheld(
                        "Routing chooses no key for this engine.",
                        &[MEDIA_KEYS],
                    ));
                }
                if !credentials.media_listing_ready(now_ms()) {
                    return Err(super::provider_refusal(
                        "account_selection_unavailable",
                        "Routing can't read the vault's list of media keys right now: the last list is stale, or reading it failed. Retry shortly.",
                    ));
                }
                if !credentials.listed_credentials().iter().any(|row| {
                    crate::account_selection::class_context::media_credential_serves(
                        row,
                        &request.provider,
                    )
                }) {
                    return Err(super::provider_refusal(
                        "auth_required",
                        "No active API key in the vault's media-provider category serves this engine's provider. Add or enable one before using this engine.",
                    ));
                }
                Ok(())
            };
            check_listing().map_err(route_refusal)?;
            ctx.classes
                .as_mut()
                .ok_or_else(|| route_refusal(account_unavailable("Routing's account context isn't loaded yet, so it can't choose a media account. Retry shortly.")))?
                .for_engine(&request.provider, &request.model)
                .map_err(|error| route_refusal(store_unavailable(error)))?;
        }
        if let Some(next) = examine {
            *next = saved_reset::after_refusal(parsed, &ctx);
            return Ok(None);
        }
        let record = record(request, consumer, first_catalog_pending);
        match account_selection::admission::account_for_parsed(
            parsed,
            &authority.principal,
            ctx,
            Some(record),
            None,
            choice.as_ref(),
        ) {
            OpReply::Result(result) => Ok(Some(result)),
            error if account_selection::admission::needs_rekey_retry(&error) => Ok(None),
            error if engine_decision || media_caller => Err(op_refusal(error)),
            error => Err(name_withheld_keys(op_refusal(error), deps)),
        }
    };
    let admit = |opened: saved_reset::Opened| match attempt(opened.clone(), None) {
        Ok(None) => attempt(opened, None),
        response => response,
    };
    let response = saved_reset::instead_of(
        admit(saved_reset::Opened::default()),
        |refusal: &Refusal| {
            saved_reset::concerns(refusal.code.as_str())
                && choice.is_none()
                && !budget.as_ref().is_some_and(|budget| {
                    budget.rolled_back() || budget.search_allocation().is_some()
                })
        },
        saved_resets_can_help,
        |opened| {
            let mut next = saved_reset::Next::Refuse;
            match attempt(opened, Some(&mut next)) {
                Ok(_) => next,
                Err(_) => saved_reset::Next::Refuse,
            }
        },
        admit,
        |retry_at_ms| op_refusal(saved_reset::wait_reply(retry_at_ms, now_ms() as i64)),
    );
    let refusal = match response {
        Ok(Some(answer)) => return Ok(answer),
        Ok(None) => Refusal::with(RefusalCode::AccountSelectionUnavailable,
            "The vault account identity changed again while routing prepared this admission; retry shortly.",
            &json!({"retry_after_s": 1})),
        Err(refusal) => refusal,
    };
    if at_dispatch || budget.as_ref().is_some_and(|budget| budget.rolled_back()) {
        return Err(refusal);
    }
    match read_replay()? {
        Some(first) => {
            if let Some(pass) = budget.as_ref().filter(|pass| pass.is_choice_commit()) {
                pass.mark_replay();
            }
            replay(first)
        }
        None => Err(refusal),
    }
}

#[allow(clippy::too_many_arguments)]
fn media_search_context(
    deps: &Deps<'_>,
    config: std::sync::Arc<crate::config_overrides::LiveConfig>,
    flags: crate::config_overrides::AccountSelectionFlags,
    policy: &striatum_core::accounts::AllocatorPolicy,
    request: &AccountForRequest,
    raw: &Value,
    consumer: Option<&str>,
    parsed: &account_selection::admission::AccountForParams,
) -> Result<media_admission::SearchContext, Refusal> {
    if !crate::broca_credentials::wait_for_first_listing(deps.broca_credentials) {
        return Err(op_refusal(crate::broca_credentials::listing_not_ready(
            raw, true,
        )));
    }
    checking("account_context");
    // The credentials and their freshness are read together. A refresh while
    // building the context cannot certify the keys of an older listing.
    let (listing, read_at) = {
        let live = deps.broca_credentials.lock().map_err(store_unavailable)?;
        (live.snapshot(), now_ms())
    };
    #[cfg(test)]
    account_selection::admission::run_after_roster_hook(&format!(
        "media-search-listing:{}",
        request.admission_id
    ));
    if listing.withheld_groups().contains(&MEDIA_KEYS) {
        return Err(keys_withheld(
            "Routing chooses no key for this engine.",
            &[MEDIA_KEYS],
        ));
    }
    if !listing.media_listing_ready(read_at) {
        return Err(account_unavailable("Routing can't read the vault's list of media keys right now: the last list is stale, or reading it failed. Retry shortly."));
    }
    let accounts = crate::ACCOUNT_QUOTA.get();
    let mut classes = account_selection::ClassContext::load_for_media_search(
        deps.store,
        deps.broca_credentials,
        config.clone(),
        accounts,
        listing,
        read_at as i64,
    )
    .map_err(|error| context_unavailable(super::store_refusal(error)))?;
    apply_credit_policy(&mut classes, &config, &request.model, consumer);
    classes
        .for_engine(&request.provider, &request.model)
        .map_err(store_unavailable)?;
    let ctx = account_selection::Ctx {
        store: deps.store.as_ref(),
        accounts,
        flags,
        policy,
        now_ms: read_at as i64,
        classes: Some(classes),
    };
    Ok(media_admission::SearchContext::new(ctx, parsed))
}

fn search_other_key(
    deps: &Deps<'_>,
    authority: &AccountCaller<'_>,
    record: AdmissionRecord,
    parsed: account_selection::admission::AccountForParams,
    mut search: Result<media_admission::SearchContext, Refusal>,
) -> Result<Value, Refusal> {
    use account_selection::other_key::Source;
    use media_admission::Search;

    let other = record
        .request
        .other_key
        .as_ref()
        .expect("validated other_key");
    let original_id = authority.admission_key(&other.admission_id);
    let principal = authority.principal.clone();
    let reply = crate::account_writer::execute_with_error(
        deps.store,
        striatum_store::AccountCommandKind::Admit,
        move |tx| {
            checking("other_key_original");
            let other = record
                .request
                .other_key
                .as_ref()
                .expect("validated other_key");
            let (message, keys_exhausted) = match media_admission::original(
                tx,
                &principal,
                &original_id,
                &other.limited_keys,
                &parsed,
            )? {
                Source::Valid(original) => {
                    // A listing failure says nothing about whether the named
                    // admission is an unused reservation for this job.
                    let search = search
                        .as_mut()
                        .map_err(|refusal| AdmissionError::Refusal(refusal.clone()))?;
                    match search.search(
                        tx,
                        &principal,
                        parsed.clone(),
                        original,
                        &other.limited_keys,
                    )? {
                        Search::Grant(answer) => {
                            return record.finish(
                                tx,
                                OpReply::Result(answer),
                                tx.now_ms(),
                                search.classes(),
                            );
                        }
                        Search::Unavailable(reply) => {
                            return Err(AdmissionError::Refusal(op_refusal(reply)))
                        }
                        Search::Empty { keys_exhausted } => (
                            "Routing found no eligible alternate media key for this job",
                            keys_exhausted,
                        ),
                    }
                }
                Source::Missing => (
                    "Routing has no original media admission for this job",
                    false,
                ),
                Source::Invalid => {
                    return Err(AdmissionError::Refusal(Refusal::invalid_request(
                        "other_key.admission_id",
                        "Name an unused, held admission for this media job and decision",
                    )))
                }
                Source::CredentialNotLimited => {
                    return Err(AdmissionError::Refusal(Refusal::invalid_request(
                        "other_key.limited_keys",
                        "Include the original admission's credential in limited_keys",
                    )))
                }
            };
            let detail = if keys_exhausted {
                json!({"keys_exhausted":true})
            } else {
                json!({})
            };
            record.finish(
                tx,
                OpReply::typed(NO_OTHER_KEY, message, detail),
                tx.now_ms(),
                None,
            )
        },
    );
    match reply {
        Ok(OpReply::Result(answer)) | Err(AdmissionError::Replay(answer)) => Ok(answer),
        Ok(error) => Err(op_refusal(error)),
        Err(AdmissionError::Refusal(refusal)) => Err(refusal),
        Err(AdmissionError::Store(error)) => Err(store_unavailable(error)),
        Err(AdmissionError::Budget | AdmissionError::Preview(_)) => {
            unreachable!("media admissions do not enter the spending workflow")
        }
    }
}

fn saved_resets_can_help() -> bool {
    crate::ACCOUNT_QUOTA.get().is_some_and(|accounts| {
        accounts
            .lock()
            .is_ok_and(|accounts| accounts.saved_resets.can_help())
    })
}

/// Admission's refusal when there is no model catalog routing may use yet. It
/// keeps the code and retry time callers already get on a new computer.
pub(crate) fn catalog_not_ready(
    params: &Value,
    message: &str,
    cause: &str,
    reason: &str,
) -> Refusal {
    op_refusal(crate::broca_credentials::not_loaded(
        params, message, cause, reason,
    ))
}

fn op_refusal(reply: OpReply) -> Refusal {
    match reply {
        OpReply::Error {
            code,
            message,
            detail,
        } => account_refusal(&code, message, detail.as_ref()),
        OpReply::Result(_) => internal_unavailable("expected refusal"),
    }
}

pub(crate) fn login_not_required() -> Refusal {
    Refusal::with(
        RefusalCode::AccountUnservable,
        "The selected runner serves this model without a login; there is no account to admit.",
        &json!({"reason": "login_not_required"}),
    )
}

/// Public replay data captured before enqueue, so the writer can record a
/// media refusal or commit a grant and its reply atomically.
#[derive(Clone)]
pub(crate) struct AdmissionRecord {
    principal: String,
    media_caller: bool,
    request: AccountForRequest,
    body_json: String,
    bound_tier: Option<String>,
    pub(crate) first_catalog_pending: bool,
    limits: AccountLimits,
    consumer: Option<String>,
    plain_replay: bool,
    #[cfg(test)]
    answer_mutation: Option<fn(&mut Value)>,
}

#[cfg(test)]
static FINISH_ANSWERS: std::sync::LazyLock<
    std::sync::Mutex<std::collections::BTreeMap<String, fn(&mut Value)>>,
> = std::sync::LazyLock::new(Default::default);

#[cfg(test)]
pub(crate) fn inject_finish_answer(admission_id: &str, mutation: fn(&mut Value)) {
    assert!(FINISH_ANSWERS
        .lock()
        .unwrap()
        .insert(admission_id.into(), mutation)
        .is_none());
}

#[derive(Debug)]
pub(crate) enum AdmissionError {
    Store(striatum_core::RouteStateStoreError),
    Refusal(Refusal),
    Preview(OpReply),
    Replay(Value),
    Budget,
}

impl From<striatum_core::RouteStateStoreError> for AdmissionError {
    fn from(error: striatum_core::RouteStateStoreError) -> Self {
        Self::Store(error)
    }
}

impl striatum_store::AccountCommandError for AdmissionError {
    fn store_error(&self) -> Option<&striatum_core::RouteStateStoreError> {
        match self {
            Self::Store(error) => Some(error),
            Self::Refusal(_) | Self::Preview(_) | Self::Replay(_) | Self::Budget => None,
        }
    }
}

impl AdmissionRecord {
    pub(crate) fn choice_dispatch_replay(
        &self,
        tx: &crate::account_state::AccountCommand<'_>,
        pass: &super::budget::Pass,
        principal: &str,
        allocator_id: &str,
        named: &RequestDecision,
    ) -> Result<(), AdmissionError> {
        let Some(first) = tx.v1_admission(&self.principal, &self.request.admission_id)? else {
            return Ok(());
        };
        pass.mark_replay();
        let answer = standing_answer(first, &self.body_json).map_err(AdmissionError::Refusal)?;
        let recorded = if self.plain_replay {
            None
        } else {
            tx.admission_for_replay(principal, allocator_id)?
        };
        let rule = replay_rule(
            &answer,
            recorded
                .as_ref()
                .map(|recorded| recorded.row.pin_id.as_str()),
            recorded
                .as_ref()
                .and_then(|recorded| recorded.row.replay_cost_fact.as_deref()),
            &self.request,
            named
                .if_read()
                .map(|decision| decision.facts().cost_restriction),
            self.plain_replay,
        )
        .map_err(AdmissionError::Refusal)?;
        let answer = replay_admission_tx(tx, answer, rule, &self.request, principal, allocator_id)
            .map_err(AdmissionError::Refusal)?;
        Err(AdmissionError::Preview(OpReply::Result(answer)))
    }
    pub(crate) fn finish(
        &self,
        tx: &crate::account_state::AccountCommand<'_>,
        reply: OpReply,
        now: i64,
        classes: Option<&account_selection::ClassContext>,
    ) -> Result<OpReply, AdmissionError> {
        let answer = match reply {
            OpReply::Result(result) => {
                #[cfg(test)]
                let result = {
                    let mut result = result;
                    if let Some(mutation) = self.answer_mutation {
                        mutation(&mut result);
                    }
                    result
                };
                self.answer(&result, classes)
                    .map_err(AdmissionError::Refusal)?
            }
            OpReply::Error {
                code,
                message,
                detail,
            } if self.media_caller && self.request.other_key.is_some() && code == NO_OTHER_KEY => {
                let mut stored = json!({"message": message});
                if detail.as_ref().is_some_and(keys_exhausted) {
                    stored["keys_exhausted"] = json!(true);
                }
                json!({(STORED_NO_OTHER_KEY): stored})
            }
            error => return Ok(error),
        };
        let write = tx.v1_record_admission(
            &self.principal,
            &self.request.admission_id,
            &V1Recorded {
                body_json: self.body_json.clone(),
                answer_json: answer.to_string(),
            },
            now,
        )?;
        let standing = match write {
            V1AdmissionWrite::Standing(first) if self.media_caller => {
                // A refusal has no allocator row to prevent a racing request
                // from reserving an account or moving a pin. Roll back the loser
                // even if its caller will receive a successful replay.
                return Err(match standing_answer(first, &self.body_json) {
                    Ok(answer) => AdmissionError::Replay(answer),
                    Err(refusal) => AdmissionError::Refusal(refusal),
                });
            }
            V1AdmissionWrite::Inserted(row) | V1AdmissionWrite::Standing(row) => row,
        };
        match standing_answer(standing, &self.body_json) {
            Ok(answer) => Ok(OpReply::Result(answer)),
            Err(refusal) => Ok(OpReply::typed(
                refusal.code.as_str(),
                refusal.message,
                json!(refusal.detail),
            )),
        }
    }

    fn answer(
        &self,
        result: &Value,
        classes: Option<&account_selection::ClassContext>,
    ) -> Result<Value, Refusal> {
        let request = &self.request;
        let bound_tier = &self.bound_tier;
        let limits = self.limits.resolve(
            classes,
            &request.provider,
            &request.model,
            result["account"]["method"].as_str().unwrap_or("oauth"),
            self.consumer.as_deref(),
        );
        let answer = admission_answer(result, request, Some(limits))?;
        let chosen = answer["service_tier_chosen"].as_str();
        // A grant's renewal keeps its chosen tier while its pin isn't current,
        // even when neither the request nor its decision names that tier.
        if self.media_caller
            && request.mode() == AccountMode::Renew
            && result[media_admission::FROZEN_RENEWAL_TIER]
                .as_str()
                .is_some_and(|tier| chosen == Some(tier))
        {
            return Ok(answer);
        }
        let effective_tier = bound_tier
            .as_deref()
            .filter(|tier| *tier != "standard")
            .and_then(ServiceTier::parse)
            .or(request.service_tier);
        // A decision fixes the service tier; the general contract check permits
        // a step-down, so decision-bound admissions must also require equality.
        if !check_chosen(effective_tier, chosen)
            || bound_tier
                .as_deref()
                .is_some_and(|tier| tier != "standard" && chosen != Some(tier))
        {
            checking("chosen_service_tier");
            let mut refusal = Refusal::account_unservable(
                AccountUnservableReason::BoundTierUnavailable,
                vec![],
                vec![],
            );
            refusal.message = "No account can serve this routing decision's service tier any more, and a bound decision never steps down to a lower tier. Ask routing for a new decision.".into();
            return Err(refusal);
        }
        Ok(answer)
    }
}

#[allow(clippy::too_many_arguments)]
fn continue_account(
    params: &Value,
    caller: &Caller,
    authority: &AccountCaller<'_>,
    deps: &Deps<'_>,
    call: &account_selection::call_log::AccountCall,
    budget: Option<super::budget::Pass>,
    limits: &AccountLimits,
    selection: Option<&V1Decision>,
    decision: &RequestDecision,
    choice: Option<SpendingChoice>,
) -> Result<Value, Refusal> {
    checking("continuation_parse");
    super::refuse_unknown_members(
        params,
        &[
            "mode",
            "run_id",
            "admission_id",
            "conversation_key",
            "previous_decision_id",
            "exhausted",
            "selection_id",
            "head_turn",
            "card",
        ],
    )?;
    super::shapes::closed(
        params,
        "exhausted",
        &[
            "credential_id",
            "account",
            "limit_window",
            "pool",
            "resets_at_ms",
            "retry_after_s",
            "observed_at_ms",
        ],
    )?;
    let validated = budget
        .as_ref()
        .and_then(super::budget::Pass::choice_continue_request);
    let request = if budget
        .as_ref()
        .is_some_and(super::budget::Pass::at_choice_dispatch)
    {
        // The same authorized request already passed the wire checks. The
        // live proposal does not need a second catalog description to parse it.
        validated
            .and_then(|request| request.get())
            .cloned()
            .ok_or_else(|| internal_unavailable("continuation is missing its validated request"))?
    } else {
        let describe = serde_json::from_value(super::describe::describe(deps)?)
            .map_err(internal_unavailable)?;
        let mut request =
            cortexkit_role_routing::account_continue::parse_continue_request(params, &describe)?;
        // The session reference keys both the admission and its continuation
        // replay, so different sessions of the same owner cannot collide.
        if let Some(scope) = authority.session {
            request.admission_id = authority.admission_key(&request.admission_id);
            request.selection_id = authority.admission_key(&request.selection_id);
            request.conversation_key = scope.reference.clone();
        }
        if let Some(validated) = validated {
            let _ = validated.set(request.clone());
        }
        request
    };
    // Both allocation and saved-answer replay need the original payer, even
    // if the live account listing is unavailable. A choice dispatch already
    // checked the same binding and uses the allocation probe's saved inputs.
    let origin = if request.exhausted.limit_window == BILLING_EXHAUSTED
        && !budget
            .as_ref()
            .is_some_and(super::budget::Pass::at_choice_dispatch)
    {
        let origin = account_selection::ContinuationOrigin::read(
            deps.store,
            &authority.principal,
            &request.admission_id,
            crate::now_ms() as i64,
            true,
        )?;
        if let Some(refusal) = origin.billing_refusal(call) {
            return Ok(refusal);
        }
        Some(origin)
    } else {
        None
    };
    let config = super::operator_config(deps);
    let flags = config.account_flags();
    let policy = config.allocator_policy("");
    checking("account_context");
    let mut ctx = match super::account_ctx_for(deps, flags, &policy, choice.is_some()) {
        Ok(ctx) => ctx,
        Err(error) => {
            // A committed offer or hold needs no live listing to replay. The
            // ordinary allocation checks the same key inside its writer command.
            let principal = authority.principal.clone();
            let selection = request.selection_id.clone();
            let recorded = crate::account_writer::execute(
                deps.store,
                striatum_store::AccountCommandKind::Replay,
                move |tx| tx.continuation(&principal, &selection),
            )
            .map_err(store_unavailable)?;
            if let Some(recorded) = recorded {
                if let Some(pass) = &budget {
                    pass.mark_replay();
                }
                let mut answer = account_selection::replay_continuation(recorded, &request)?;
                super::budget::project_hold(&mut answer, caller);
                return Ok(answer);
            }
            return Err(context_unavailable(error));
        }
    };
    withhold_credit(
        &mut ctx,
        deps,
        selection.map_or("", |selection| selection.model.as_str()),
        selection.map(|selection| selection.consumer.as_str()),
    );
    checking("continuation_allocation");
    let mut answer = account_selection::continue_account_with_call(
        &request,
        &authority.principal,
        authority.module,
        caller
            .scope
            .as_ref()
            .and_then(|scope| scope.project_id.as_deref()),
        &ctx,
        Some(call.clone()),
        budget,
        Some(limits),
        decision,
        choice,
        origin,
    )?;
    super::budget::project_hold(&mut answer, caller);
    Ok(answer)
}

fn keys_exhausted(detail: &Value) -> bool {
    detail.get("keys_exhausted").and_then(Value::as_bool) == Some(true)
}

pub(super) fn no_other_key(message: String, exhausted: bool) -> Refusal {
    let mut refusal = Refusal::new(RefusalCode::parse(NO_OTHER_KEY), message);
    if exhausted {
        refusal.detail.insert("keys_exhausted".into(), json!(true));
    }
    refusal
}

/// A durable refusal reserves the request ID, but neither a refusal nor an
/// unreadable record is evidence of an admission.
pub(crate) fn granted_admission_body(first: &V1Recorded) -> Option<Value> {
    let answer: Value = serde_json::from_str(&first.answer_json).ok()?;
    if answer.as_object()?.contains_key(STORED_NO_OTHER_KEY) {
        return None;
    }
    let body: Value = serde_json::from_str(&first.body_json).ok()?;
    body.is_object().then_some(body)
}

fn admission_replay_conflict(message: impl Into<String>) -> Refusal {
    use crate::causes::{accounts, local_cause};
    accounts::attach(
        Refusal::new(RefusalCode::AdmissionConflict, message),
        local_cause(&accounts::ADMISSION_CONFLICT, []),
    )
}

/// The first admission's answer when `body_json` is the same body, and
/// `admission_conflict` when it is not.
fn standing_answer(first: V1Recorded, body_json: &str) -> Result<Value, Refusal> {
    checking("admission_replay");
    if first.body_json != body_json {
        return Err(admission_replay_conflict(
            "this admission_id was already used with a different body",
        ));
    }
    let answer: Value = serde_json::from_str(&first.answer_json).map_err(|error| {
        store_unavailable(StoreFailure::from(error).within("stored admission answer undecodable"))
    })?;
    if let Some(stored) = answer.get(STORED_NO_OTHER_KEY) {
        let message = stored["message"]
            .as_str()
            .ok_or_else(|| store_unavailable("stored no_other_key has no message"))?;
        let exhausted = match stored.get("keys_exhausted") {
            None => false,
            Some(Value::Bool(true)) => true,
            Some(_) => {
                return Err(store_unavailable(
                    "stored no_other_key has invalid keys_exhausted",
                ))
            }
        };
        return Err(no_other_key(message.into(), exhausted));
    }
    super::budget::hold_in(&answer).map_err(store_unavailable)?;
    Ok(answer)
}

fn replay_admission(
    first: striatum_store::V1AdmissionReplay,
    body_json: &str,
    request: &AccountForRequest,
    authority: &AccountCaller<'_>,
    deps: &Deps<'_>,
    named: &RequestDecision,
    plain: bool,
) -> Result<Value, Refusal> {
    let original = standing_answer(first.recorded, body_json)?;
    let rule = replay_rule(
        &original,
        first.pin_id.as_deref(),
        first.cost_fact.as_deref(),
        request,
        if request.decision_id.is_some() {
            named
                .get()
                .map_err(store_unavailable)?
                .map(|decision| decision.facts().cost_restriction)
        } else {
            None
        },
        plain,
    )?;
    let principal = authority.principal.clone();
    let id = authority.admission_key(&request.admission_id);
    let request = request.clone();
    crate::account_writer::execute(
        deps.store,
        striatum_store::AccountCommandKind::Replay,
        move |tx| {
            Ok(replay_admission_tx(
                tx,
                original.clone(),
                rule,
                &request,
                &principal,
                &id,
            ))
        },
    )
    .map_err(store_unavailable)?
}

#[derive(Clone, Copy)]
enum ReplayRule {
    Known(Option<striatum_store::CostRestriction>),
    StoredAnswerOnly,
}

fn replay_rule(
    answer: &Value,
    pin_id: Option<&str>,
    cost_fact: Option<&str>,
    request: &AccountForRequest,
    named_rule: Option<Option<striatum_store::CostRestriction>>,
    plain: bool,
) -> Result<ReplayRule, Refusal> {
    use account_selection::admission::cost;
    let rule = if let Some(pin_id) = pin_id {
        cost::replay_rule(pin_id, cost_fact).map_err(store_unavailable)?
    } else {
        let missing_proof = || {
            admission_replay_conflict(format!(
                "admission {} has ended and its cost proof was pruned with the allocation",
                request.admission_id,
            ))
        };
        if request.cost.is_some() || named_rule.flatten().is_some() {
            return Err(missing_proof());
        }
        let stored: AccountForAnswer =
            serde::Deserialize::deserialize(answer).map_err(store_unavailable)?;
        // The reserved prefix on covered-only pins did not exist in older
        // versions. It rules out a legacy answer but cannot prove the rule.
        if cost_fact.is_some()
            || answer.get("cost").is_some()
            || stored
                .pin
                .id
                .starts_with(striatum_store::AccountAdmissionRow::RESTRICTED_PIN_PREFIX)
        {
            return Err(missing_proof());
        }
        if !plain {
            // Older retention could leave just the v1 row. Repeat its
            // matching historical answer without projecting a placement.
            return Ok(ReplayRule::StoredAnswerOnly);
        }
        // Plain admits skip the allocation lookup even when the row still
        // exists and may have a live continuation to project.
        None
    };
    if request.cost.is_some() {
        cost::check_decision_rule(rule, Some(striatum_store::CostRestriction::NothingExtra))
            .map_err(store_unavailable)?;
    }
    if let Some(named_rule) = named_rule {
        cost::check_decision_rule(rule, named_rule).map_err(store_unavailable)?;
    }
    Ok(ReplayRule::Known(rule))
}

fn replay_admission_tx(
    tx: &crate::account_state::AccountCommand<'_>,
    original: Value,
    rule: ReplayRule,
    request: &AccountForRequest,
    principal: &str,
    id: &str,
) -> Result<Value, Refusal> {
    let ReplayRule::Known(rule) = rule else {
        return Ok(original);
    };
    if request.mode().as_str() != "admit" {
        return Ok(original);
    }
    let current = (|| {
        // A started admission is open, so the state answers without SQL.
        if !tx
            .open_admission(principal, id)?
            .is_some_and(|row| row.state == "started")
        {
            return Ok(None);
        }
        tx.latest_used_continuation(principal, id)
    })()
    .map_err(store_unavailable)?;
    let Some(current) = current else {
        return Ok(original);
    };
    use account_selection::admission::cost;
    cost::check_decision_rule(
        rule,
        cost::pin_rule(&current.pin_id).map_err(store_unavailable)?,
    )
    .map_err(store_unavailable)?;
    // Keep the public admission id while returning the last used offer's
    // serving decision, pin and frozen limits.
    let mut result: Value = serde_json::from_str(&current.reply_json).map_err(store_unavailable)?;
    result["admission"]["state"] = json!(current.state);
    if let Some(cost) = request.cost {
        result["cost"] = json!(cost);
    }
    let limits = recorded_limits(&result).map_err(store_unavailable)?;
    account_for_answer(
        &result,
        &request.admission_id,
        request.mode(),
        Some(&current.decision_id),
        limits,
    )
}

fn admission_answer(
    result: &Value,
    request: &AccountForRequest,
    limits: Option<ResolvedLimits>,
) -> Result<Value, Refusal> {
    account_for_answer(
        result,
        &request.admission_id,
        request.mode(),
        request.decision_id.as_deref(),
        limits,
    )
}

pub(crate) fn caller_bearing_answer(
    result: &Value,
    admission_id: &str,
    mode: AccountMode,
) -> Result<Value, Refusal> {
    let limits = recorded_limits(result).map_err(store_unavailable)?;
    // The allocator already chose which decision to echo. If a continuation
    // switched logins, replay returns the decision for the current login.
    account_for_answer(result, admission_id, mode, None, limits)
}

pub(crate) fn caller_bearing_refusal(
    code: &str,
    message: String,
    mut detail: Option<Value>,
) -> Refusal {
    // The budget check already supplied the spending limit and any card ID.
    // Forward them without applying the allocator's detail mapping.
    if code == "spend_limit_reached" {
        return Refusal::with(RefusalCode::SpendLimitReached, message, &detail);
    }
    if code == RefusalCode::SpendingUnsettled.as_str() {
        return account_refusal(code, message, detail.as_ref());
    }
    if let Some(fields) = detail.as_mut().and_then(Value::as_object_mut) {
        // A missing reset lets the adapter derive it from a retry delay. A
        // legacy null would overwrite that derived reset when copied back.
        fields.retain(|_, value| !value.is_null());
    }
    let mut refusal = account_refusal(code, message, detail.as_ref());
    // Exclusions can inform quota retry calculation without appearing in the
    // reply. Selection unavailability deliberately exposes candidate diagnostics
    // so the caller can see why no login could be used yet.
    if refusal.code != RefusalCode::AccountSelectionUnavailable {
        for key in ["code", "exclusions", "eligible_accounts_not_offered"] {
            refusal.detail.remove(key);
        }
    }
    if let Some(detail) = detail {
        if let Some(id) = detail["decision_id"].as_str() {
            refusal.detail.insert("decision_id".into(), json!(id));
        }
        if refusal.code == RefusalCode::AccountHold {
            if let Some(seconds) = detail["retry_after_s"].as_u64() {
                refusal
                    .detail
                    .insert("retry_after_s".into(), json!(seconds));
            }
        }
    }
    refusal
}

/// Both request parsers use this wire shape. The allocator keeps its own pin
/// mode and timestamps internally; the public pin names the request mode and
/// uses Unix milliseconds.
fn account_for_answer(
    result: &Value,
    admission_id: &str,
    mode: AccountMode,
    decision_id: Option<&str>,
    limits: Option<ResolvedLimits>,
) -> Result<Value, Refusal> {
    let text = |value: &Value| value.as_str().map(str::to_owned);
    let ms = |value: &Value| {
        value
            .as_str()
            .and_then(striatum_core::quota_extract::parse_rfc3339_ms)
            .map(|ms| ms.max(0) as u64)
    };
    let missing = |what: &str| {
        let mut refusal = Refusal::account_unservable(
            AccountUnservableReason::AllocatorInvariant,
            vec![],
            vec![],
        );
        refusal.message = format!("the allocator's answer has no {what}");
        refusal
    };
    let reason = &result["reason"];
    let reason_code = match &reason["code"] {
        Value::String(code) => code.clone(),
        Value::Object(object) => object
            .get("code")
            .and_then(Value::as_str)
            .map(str::to_owned)
            .unwrap_or_else(|| Value::Object(object.clone()).to_string()),
        other => other.to_string(),
    };
    let mut answer = AccountForAnswer::new(
        Admission {
            id: admission_id.to_owned(),
            state: text(&result["admission"]["state"]).ok_or_else(|| missing("admission state"))?,
        },
        Account {
            provider: text(&result["account"]["provider"]).ok_or_else(|| missing("provider"))?,
            account_id: text(&result["account"]["account_id"])
                .ok_or_else(|| missing("account id"))?,
            credential_id: text(&result["account"]["credential_id"])
                .ok_or_else(|| missing("credential id"))?,
            method: text(&result["account"]["method"]).unwrap_or_else(|| "oauth".into()),
        },
        AccountPin::new(
            text(&result["pin"]["id"]).ok_or_else(|| missing("pin id"))?,
            result["pin"]["generation"]
                .as_u64()
                .ok_or_else(|| missing("pin generation"))?,
            ms(&result["pin"]["affinity_expires_at"]).ok_or_else(|| missing("affinity expiry"))?,
            ms(&result["pin"]["admission_valid_until"])
                .ok_or_else(|| missing("admission validity"))?,
            ms(&result["pin"]["lease_valid_until"]).ok_or_else(|| missing("lease validity"))?,
            mode,
        ),
        AccountReason {
            code: AccountReasonCode::parse(&reason_code),
            decision_id: decision_id
                .map(str::to_owned)
                .or_else(|| text(&reason["decision_id"]))
                .ok_or_else(|| missing("decision id"))?,
            policy_version: match &reason["policy_version"] {
                Value::String(version) => version.clone(),
                other => other.to_string(),
            },
            quota_fetched_at_ms: ms(&reason["quota_fetched_at"]),
            quota_age_band: text(&reason["quota_age_band"]).unwrap_or_else(|| "unknown".into()),
        },
    );
    if let Some(tier) = result["service_tier_chosen"]
        .as_str()
        .and_then(ServiceTier::parse)
    {
        answer = answer.with_service_tier_chosen(tier);
    }
    if let Some(hold) = super::budget::hold_in(result).map_err(internal_unavailable)? {
        answer = answer.with_budget_hold(hold);
    }
    if result[super::budget::PAID_CREDITS] == true {
        answer = answer.with_paid_credits();
    }
    if let Some(limits) = limits {
        answer = answer.with_limits(limits);
    }
    if let Some(cost) = result.get("cost") {
        answer = answer
            .with_cost(serde_json::from_value::<Cost>(cost.clone()).map_err(store_unavailable)?);
    }
    serde_json::to_value(answer).map_err(internal_unavailable)
}

/// The allocator's refusal in v1 shape. A hold and an unavailable quota pool are
/// timed by the wait the allocator states, capped at the next quota recheck
/// when typed exclusions identify quota as the recovery cause. Account-selection unavailability
/// also preserves candidate exclusions and an optional short retry delay.
/// Legacy codes the contract does not declare (`store_error`,
/// `internal_error`, `unscoped_caller`) become the transient
/// `account_selection_unavailable`. Stable `no_eligible_account` becomes
/// `account_unservable`. `account_selection_disabled`
/// is preserved verbatim so it stays distinguishable from quota or
/// authentication refusals; the contract declares it (0.5.2) as untimed
/// with empty detail. A legacy `account_selection_unsupported` that reaches
/// this adapter means no credential of the right kind served the request,
/// so it becomes the untimed `auth_required`, never a transient retry.
/// `concurrency_full` becomes `no_route` with that reason and the allocator's
/// `reset_at_ms`: a wait for a free slot, never an unavailable allocator.
/// This arm is the backstop.
fn account_refusal(code: &str, message: String, detail: Option<&Value>) -> Refusal {
    if code == RefusalCode::SpendingUnsettled.as_str() {
        return Refusal::with(RefusalCode::SpendingUnsettled, message, &detail);
    }
    if code == NO_OTHER_KEY {
        return no_other_key(message, detail.is_some_and(keys_exhausted));
    }
    if let Some(detail) = detail {
        crate::account_refusal_log::allocator_refusal(detail);
    }
    let wait_until = || {
        detail
            .and_then(|detail| detail.get("retry_after_s"))
            .and_then(Value::as_u64)
            .map(|seconds| now_ms() + seconds * 1000)
    };
    let mut refusal = match code {
        "account_hold" => {
            let retry_at = detail
                .and_then(|detail| detail["transient_retry_at_ms"].as_u64())
                .or_else(wait_until);
            let mut refusal = Refusal::account_hold(retry_at.unwrap_or_else(now_ms));
            if let Some(reason) = detail
                .and_then(|detail| detail.get("reason"))
                .and_then(Value::as_str)
            {
                refusal.detail.insert("reason".into(), json!(reason));
            }
            refusal
        }
        // The allocator's own instant, unconverted: a time derived from
        // `retry_after_s` would round it to seconds from a later clock read.
        "concurrency_full" => {
            let mut refusal = Refusal::no_route(
                NoRouteReason::ConcurrencyFull,
                detail
                    .and_then(|detail| detail.get("reset_at_ms"))
                    .and_then(Value::as_u64),
            );
            // What the wait is for, when it isn't a full place. It informs only:
            // a reader that doesn't know it waits all the same.
            if let Some(waiting_for) = detail.and_then(|detail| detail.get("waiting_for")) {
                refusal
                    .detail
                    .insert("waiting_for".into(), waiting_for.clone());
            }
            refusal
        }
        "account_pool_exhausted" => Refusal::account_pool_exhausted(
            // A route fence states its end exactly; the allocator's own
            // exhaustion states only a wait.
            detail
                .and_then(|detail| detail.get("reset_at_ms"))
                .and_then(Value::as_u64)
                .or_else(wait_until),
        ),
        "account_pool_reserve_limited" => {
            let mut refusal = Refusal::new(RefusalCode::parse(code), message.clone());
            if let Some(reset) = detail
                .and_then(|detail| detail.get("reset_at_ms"))
                .and_then(Value::as_u64)
                .or_else(wait_until)
            {
                refusal.detail.insert("reset_at_ms".into(), json!(reset));
            }
            refusal
        }
        "invalid_request" => {
            let mut refusal = Refusal::invalid_request(
                detail
                    .and_then(|detail| detail.get("field"))
                    .and_then(Value::as_str)
                    .unwrap_or("params"),
                message.clone(),
            );
            if let Some(exclusions) = detail.and_then(|detail| detail.get("exclusions")) {
                refusal
                    .detail
                    .insert("exclusions".into(), exclusions.clone());
            }
            refusal
        }
        // Declared (0.5.2) and untimed: module-wide, use your own credential.
        "account_selection_disabled" => {
            Refusal::new(RefusalCode::AccountSelectionDisabled, message.clone())
        }
        "account_selection_unsupported" => Refusal::new(RefusalCode::AuthRequired, message.clone()),
        "auth_required" if detail.is_some_and(|detail| detail["cause"] == "login_condition") => {
            let detail = detail.unwrap();
            Refusal::with(
                RefusalCode::AuthRequired,
                message.clone(),
                &json!({
                    "cause": "login_condition",
                    "reasons": detail["reasons"],
                    "credential_ids": detail["credential_ids"],
                }),
            )
        }
        "account_selection_unavailable" => {
            let mut refusal = account_unavailable(message.clone());
            if let Some(detail) = detail.and_then(Value::as_object) {
                for key in [
                    "code",
                    "retry_after_s",
                    "decision_id",
                    "exclusions",
                    "retry_after_ms",
                    "cause",
                ] {
                    if let Some(value) = detail.get(key) {
                        refusal.detail.insert(key.into(), value.clone());
                    }
                }
            }
            refusal
        }
        "no_eligible_account" => {
            Refusal::account_unservable(AccountUnservableReason::NoEligibleAccount, vec![], vec![])
        }
        "account_unservable"
            if detail.is_some_and(|detail| detail["reason"] == "login_not_required") =>
        {
            login_not_required()
        }
        "account_unservable" => {
            // The allocator already used the bounded constructor. Preserve its
            // full counts rather than counting the truncated lists again.
            match detail.and_then(|detail| {
                serde_json::from_value::<AccountUnservableDetail>(detail.clone()).ok()
            }) {
                Some(detail) => {
                    let mut refusal = Refusal::account_unservable(
                        detail.reason,
                        detail.offered_credential_ids.unwrap_or_default(),
                        detail.eligible_credential_ids.unwrap_or_default(),
                    );
                    for (key, count) in [
                        ("offered_credential_count", detail.offered_credential_count),
                        (
                            "eligible_credential_count",
                            detail.eligible_credential_count,
                        ),
                    ] {
                        if refusal.detail.contains_key(key) {
                            if let Some(count) = count {
                                refusal.detail.insert(key.into(), json!(count));
                            }
                        }
                    }
                    refusal
                }
                None => Refusal::account_unservable(
                    AccountUnservableReason::Unknown("unspecified".into()),
                    vec![],
                    vec![],
                ),
            }
        }
        "store_error" | "internal_error" | "unscoped_caller" => {
            account_unavailable(message.clone())
        }
        other => Refusal::new(RefusalCode::parse(other), message.clone()),
    };
    if matches!(
        code,
        "account_pool_exhausted" | "account_pool_reserve_limited"
    ) {
        if let Some(detail) = detail.and_then(Value::as_object) {
            for key in [
                "code",
                "retry_after_s",
                "decision_id",
                "exclusions",
                "reset_at_ms",
                "eligible_accounts_not_offered",
            ] {
                if let Some(value) = detail.get(key) {
                    refusal.detail.insert(key.into(), value.clone());
                }
            }
            if let Some(reset) = cortexkit_role_routing::pool_reset::PoolReset::from_detail(detail)
            {
                refusal = refusal.with_pool_reset(reset);
            }
        }
        if let Some(reset) = refusal.detail.get("reset_at_ms").and_then(Value::as_u64) {
            if quota_recovery_exclusions(refusal.detail.get("exclusions"), reset) {
                let now = now_ms();
                let retry = super::quota_retry_hint(Some(reset), now).unwrap();
                if retry < reset {
                    refusal.detail.insert("reset_at_ms".into(), json!(retry));
                    if refusal.detail.contains_key("retry_after_s") {
                        refusal.detail.insert(
                            "retry_after_s".into(),
                            json!(retry.saturating_sub(now).div_ceil(1000)),
                        );
                    }
                }
            }
        }
    }
    refusal.message = message;
    // The allocator's added explanations are built from typed facts. Its
    // legacy detail mapping above still decides every old field independently.
    if refusal.code != RefusalCode::InvalidRequest && detail.is_none_or(Value::is_object) {
        let deadline = if code == "concurrency_full" {
            detail.and_then(|detail| detail["reset_at_ms"].as_u64())
        } else {
            refusal.wait_until_ms()
        };
        let causes = crate::causes::accounts::allocator(code, detail, deadline, now_ms());
        crate::causes::attach_to_fields(&mut refusal.detail, causes.as_ref());
    }
    account_selection::limit_window::attach(
        refusal,
        (code == "account_pool_exhausted")
            .then(|| {
                detail
                    .and_then(|detail| detail.get("limit_window"))
                    .and_then(Value::as_str)
            })
            .flatten(),
    )
}

/// Credential and route fences share the pool refusal code with quota walls.
/// When exclusions have dates, only shorten the hint if every exclusion at
/// that deadline is a quota cause. The allocator's own quota exclusions carry
/// no date and supply the deadline when present, so disregard rows next to
/// them that only explain why an account wasn't considered.
fn quota_recovery_exclusions(exclusions: Option<&Value>, reset: u64) -> bool {
    let Some(exclusions) = exclusions
        .and_then(Value::as_array)
        .filter(|rows| !rows.is_empty())
    else {
        return false;
    };
    let quota = |row: &Value| {
        matches!(
            row["reason"].as_str(),
            Some("below_reserve" | "below_broca_floor" | "scope_exhausted" | "confirmed_fence")
        )
    };
    let dated = |row: &Value| row["reset_at_ms"].as_u64().is_some();
    let undated_quota = exclusions.iter().any(|row| quota(row) && !dated(row));
    if !undated_quota && exclusions.iter().any(dated) {
        let recovering: Vec<_> = exclusions
            .iter()
            .filter(|row| row["reset_at_ms"].as_u64() == Some(reset))
            .collect();
        !recovering.is_empty() && recovering.into_iter().all(quota)
    } else {
        // Neither an account the runner didn't offer nor one the allocator
        // skipped for its route fence supplied this recovery time.
        let mut relevant = exclusions
            .iter()
            .filter(|row| match row["reason"].as_str() {
                Some("not_in_runner_candidates") => false,
                Some("route_fenced") => !dated(row),
                _ => true,
            })
            .peekable();
        relevant.peek().is_some() && relevant.all(quota)
    }
}

pub(super) async fn account_observe(
    params: &Value,
    caller: &Caller,
    deps: &Deps<'_>,
) -> Result<Value, Refusal> {
    let mut finished = None;
    let answer = crate::account_refusal_log::record(
        "route.account_observe",
        &caller.principal,
        params,
        || account_observe_inner(params, caller, deps, &mut finished),
    );
    if let (Ok(_), Some((key, end))) = (&answer, finished) {
        if let Some(budget) = super::budget::Budget::for_connection(deps.broca_credentials) {
            budget.end_run(deps.store, key, end).await;
        }
    }
    answer
}

fn account_observe_inner(
    params: &Value,
    caller: &Caller,
    deps: &Deps<'_>,
    finished: &mut Option<(super::budget::Key, super::budget::End)>,
) -> Result<Value, Refusal> {
    let runner_authority = account_caller(caller, deps);
    if let Err(refusal) = &runner_authority {
        if params["decision_id"].as_str().is_none() || params["admission_id"].as_str().is_none() {
            return Err(refusal.clone());
        }
    }
    checking("account_observe_parse");
    let mut recorded;
    let params = if params["kind"] == "model_retired" && params.get("caller").is_some() {
        // Some runners still send the caller-bearing observation envelope.
        // The supplied name must agree with the runner attested by the route.
        let authority = runner_authority.as_ref().map_err(Clone::clone)?;
        if params["caller"]["runner"].as_str() != Some(authority.module) {
            return Err(Refusal::new(
                RefusalCode::AccountNotAuthorized,
                "observation caller.runner must match the authenticated module",
            ));
        }
        recorded = params.clone();
        recorded.as_object_mut().unwrap().remove("caller");
        &recorded
    } else {
        params
    };
    super::refuse_unknown_members(params, OBSERVE_MEMBERS)?;
    let mut request =
        parse_account_observe_request_serving(params, &super::describe::capabilities())?;
    let owner_decision;
    let admission_principal;
    let media_caller;
    let authority = match runner_authority {
        Ok(authority) => {
            admission_principal = authority.principal.clone();
            media_caller = authority.session.is_none()
                && super::consumers::is_media_provider(authority.module);
            authority
        }
        Err(refusal) => {
            media_caller = false;
            if request.kind == cortexkit_role_routing::observe::ObserveKind::ModelRetired {
                return Err(refusal);
            }
            checking("observation_owner_authorization");
            let (Some(decision_id), Some(admission_id)) =
                (&request.decision_id, &request.admission_id)
            else {
                return Err(refusal);
            };
            owner_decision = deps
                .store
                .v1_decision(decision_id)
                .map_err(store_unavailable)?;
            let Some(decision) = owner_decision
                .as_ref()
                .filter(|decision| decision.principal == caller.principal)
            else {
                return Err(refusal);
            };
            checking("observation_consumer_authorization");
            super::consumers::effective(&super::operator_config(deps))
                .admit(&decision.consumer, caller)?;
            admission_principal = format!("reserved:{}", decision.runner_module);
            let admission = deps
                .store
                .v1_admission(&admission_principal, admission_id)
                .map_err(store_unavailable)?;
            let admission_body = admission.as_ref().and_then(granted_admission_body);
            checking("observation_admission_authorization");
            cortexkit_role_routing::observe::check_observe_authorization(
                cortexkit_role_routing::observe::ObserveArm::decision_owner(
                    decision_id,
                    admission_id,
                    admission_body
                        .as_ref()
                        .and_then(|body| body["decision_id"].as_str()),
                ),
                &request,
            )?;
            AccountCaller {
                module: &decision.runner_module,
                principal: caller.principal.clone(),
                session: None,
            }
        }
    };
    // The allocator reads these two as closed sets of its own.
    if let Some(origin) = &request.upstream_origin {
        checking("observation_origin");
        serde_json::from_value::<striatum_core::accounts::evidence::FrameOrigin>(json!(origin))
            .map_err(|_| {
                Refusal::invalid_request(
                    "upstream_origin",
                    format!("{origin:?} is not a frame origin"),
                )
            })?;
    }
    if let Some(source) = &request.resets_at_source {
        checking("observation_reset_source");
        serde_json::from_value::<striatum_core::accounts::evidence::ResetSource>(json!(source))
            .map_err(|_| {
                Refusal::invalid_request(
                    "resets_at_source",
                    format!("{source:?} is not a reset source"),
                )
            })?;
    }
    let config = super::operator_config(deps);
    let flags = config.account_flags();
    if request.kind == cortexkit_role_routing::observe::ObserveKind::ModelRetired {
        request.event_id = authority.admission_key(&request.event_id);
        request.admission_id = request.admission_id.map(|id| authority.admission_key(&id));
        let reply = account_selection::observations::model_retirement::observe(
            request,
            &authority.principal,
            deps.store,
            deps.broca_credentials,
            now_ms() as i64,
            flags.enabled,
        );
        return match reply {
            OpReply::Result(result) => observation_answer(&result),
            error => Err(op_refusal(error)),
        };
    }
    let mut legacy = serde_json::to_value(&request)
        .map_err(|error| provider_refusal("internal_error", error.to_string()))?;
    legacy["caller"] = json!({ "runner": authority.module });
    if authority.session.is_some() {
        legacy["event_id"] = json!(authority.admission_key(&request.event_id));
        if let Some(id) = &request.admission_id {
            legacy["admission_id"] = json!(authority.admission_key(id));
        }
    }
    let policy = config.allocator_policy("");
    checking("account_context");
    let ctx = account_ctx(deps, flags, &policy)?;
    let reply = account_selection::observations::observe_authorized(
        &legacy,
        &authority.principal,
        &admission_principal,
        admission_principal == authority.principal,
        media_caller,
        &ctx,
    );
    match reply {
        OpReply::Result(mut result) => {
            if let (Some(end), Some(id)) = (
                super::budget::End::take(&mut result).filter(|_| !media_caller),
                request.admission_id,
            ) {
                let principal = if authority.session.is_some() {
                    authority.recorded_principal()
                } else {
                    admission_principal
                };
                *finished = Some(((principal, id), end));
            }
            observation_answer(&result)
        }
        OpReply::Error {
            code,
            message,
            detail,
        } => Err(account_refusal(&code, message, detail.as_ref())),
    }
}

pub(crate) async fn cleanup_legacy_budget(
    method: &str,
    params: &Value,
    caller: &Caller,
    deps: &Deps<'_>,
    reply: &mut OpReply,
) {
    use account_selection::{ACCOUNT_OBSERVE_OP, ACCOUNT_RELEASE_OP};
    let OpReply::Result(result) = reply else {
        return;
    };
    let (Some(end), Some(id)) = (
        super::budget::End::take(result),
        params["admission_id"].as_str(),
    ) else {
        return;
    };
    if caller
        .attested_module()
        .is_some_and(super::consumers::is_media_provider)
    {
        return;
    }
    let principal = match method {
        ACCOUNT_OBSERVE_OP => caller.principal.clone(),
        ACCOUNT_RELEASE_OP if caller.binding_is_current() => {
            // A paused admission may have no allocator row. The same verified
            // caller namespace still owns its in-memory spending request.
            if let Some(authority) = caller
                .scope_authority
                .as_ref()
                .and_then(|_| account_caller(caller, deps).ok())
            {
                authority.recorded_principal()
            } else if caller.attested_module().is_some() {
                caller.principal.clone()
            } else {
                return;
            }
        }
        _ => return,
    };
    let original = (principal, id.to_owned());
    let budget = super::budget::Budget::for_connection(deps.broca_credentials).or_else(|| {
        super::budget::Budget::for_stored_key_search(deps.broca_credentials, deps.store, &original)
            .map(|(budget, _)| budget)
    });
    if let Some(budget) = budget {
        let took_back = budget.end_run(deps.store, original, end).await;
        // A pending spending card can be withdrawn even before the allocator
        // has granted an admission. That withdrawal counts as a release.
        if took_back && method == ACCOUNT_RELEASE_OP {
            result["release"]["released"] = json!(true);
        }
    }
}

/// The allocator's observation in v1 shape. `effects` names the changes it
/// applied, one sentence each; a note that the observation changed nothing
/// is not an effect, and a repeated event applied nothing.
fn observation_answer(result: &Value) -> Result<Value, Refusal> {
    let observation = &result["observation"];
    let duplicate = observation["duplicate"].as_bool().unwrap_or(false);
    let effects = if duplicate {
        Vec::new()
    } else {
        observation["effects"]
            .as_array()
            .into_iter()
            .flatten()
            .filter(|effect| effect["effect"] != "advisory")
            .map(|effect| match effect {
                Value::String(text) => text.clone(),
                other => other.to_string(),
            })
            .collect()
    };
    let answer = AccountObserveAnswer {
        observation: Observation {
            id: observation["id"]
                .as_str()
                .map(str::to_owned)
                .ok_or_else(|| provider_refusal("internal_error", "observation has no id"))?,
            duplicate,
            bound: observation["bound"].as_bool().unwrap_or(false),
            effects,
        },
    };
    serde_json::to_value(answer)
        .map_err(|error| provider_refusal("internal_error", error.to_string()))
}

/// The contract mapping for a legacy code, for the per-code tests.
#[cfg(test)]
pub(crate) fn account_refusal_for_test(code: &str) -> Refusal {
    account_refusal(code, format!("test {code}"), None)
}

/// The contract mapping with a legacy detail, for timing tests.
#[cfg(test)]
pub(crate) fn account_refusal_for_test_detail(
    code: &str,
    detail: Option<&serde_json::Value>,
) -> Refusal {
    account_refusal(code, format!("test {code}"), detail)
}

#[cfg(test)]
#[path = "../causes/accounts_tests.rs"]
mod account_cause_tests;

#[cfg(test)]
mod ordinary_pool_reset_tests;

#[cfg(test)]
mod replay_tests;

#[cfg(test)]
mod tests {
    mod quota_retry_tests;
    use super::*;
    mod unservable_tests;

    #[test]
    fn account_service_tier_absent_preserves_legacy_answer_bytes() {
        let mut params = json!({
            "provider":"openai", "model":"model", "conversation_key":"conversation", "admission_id":"one"
        });
        let mut result = json!({
            "admission":{"state":"reserved"},
            "account":{"provider":"openai","account_id":"account-1","credential_id":"oauth:1","method":"oauth"},
            "pin":{"id":"pin-1","generation":1,
                "affinity_expires_at":"1970-01-01T00:00:01Z",
                "admission_valid_until":"1970-01-01T00:00:02Z",
                "lease_valid_until":"1970-01-01T00:00:03Z"},
            "reason":{"code":"headroom","decision_id":"decision-1","policy_version":1}
        });
        let request =
            parse_account_for_request_serving(&params, super::super::describe::CAPABILITIES)
                .unwrap();
        let answer = admission_answer(&result, &request, None).unwrap();
        let baseline = json!({
            "admission":{"id":"one","state":"reserved"},
            "account":{"provider":"openai","account_id":"account-1","credential_id":"oauth:1","method":"oauth"},
            "pin":{"id":"pin-1","generation":1,"affinity_expires_at_ms":1000,
                "admission_valid_until_ms":2000,"lease_valid_until_ms":3000,"mode":"admit"},
            "reason":{"code":"headroom","decision_id":"decision-1","policy_version":"1",
                "quota_age_band":"unknown"}
        });
        assert_eq!(
            serde_json::to_vec(&answer).unwrap(),
            serde_json::to_vec(&baseline).unwrap()
        );
        params["service_tier"] = json!("standard");
        result["service_tier_chosen"] = json!("standard");
        let request =
            parse_account_for_request_serving(&params, super::super::describe::CAPABILITIES)
                .unwrap();
        let mut explicit = admission_answer(&result, &request, None).unwrap();
        assert_eq!(
            explicit
                .as_object_mut()
                .unwrap()
                .remove("service_tier_chosen"),
            Some(json!("standard"))
        );
        assert_eq!(
            serde_json::to_vec(&explicit).unwrap(),
            serde_json::to_vec(&baseline).unwrap()
        );
        for state in ["reserved", "future_admission_state"] {
            result["admission"]["state"] = json!(state);
            let answer = admission_answer(&result, &request, None).unwrap();
            let decoded: AccountForAnswer = serde_json::from_value(answer).unwrap();
            assert_eq!(decoded.admission.state, state);
        }
    }

    #[test]
    fn a_repeated_observation_applies_nothing() {
        let answer = observation_answer(&json!({"observation": {
            "id": "aco_1", "duplicate": true, "bound": true,
            "effects": [{"effect": "fenced", "account_id": "a"}]
        }}))
        .unwrap();
        assert_eq!(answer["observation"]["effects"], json!([]));
        let first = observation_answer(&json!({"observation": {
            "id": "aco_1", "duplicate": false, "bound": false,
            "effects": [{"effect": "advisory", "why": "names no admission"}, {"effect": "fenced"}]
        }}))
        .unwrap();
        assert_eq!(
            first["observation"]["effects"],
            json!([r#"{"effect":"fenced"}"#])
        );
    }

    #[test]
    fn a_hold_is_timed_and_admission_conflict_carries_no_detail() {
        let hold = account_refusal(
            "account_hold",
            "held".into(),
            Some(&json!({"code": "account_hold", "retry_after_s": 30, "decision_id": "x"})),
        );
        assert!(hold.wait_until_ms().is_some_and(|until| until > now_ms()));
        let mut conflict = account_refusal(
            "admission_conflict",
            "conflict".into(),
            Some(&json!({"code": "admission_conflict", "decision_id": "x", "exclusions": []})),
        );
        assert_eq!(conflict.code, RefusalCode::AdmissionConflict);
        assert_eq!(
            conflict.detail.remove("causes"),
            Some(json!([{"code":"admission_conflict","group":"defect"}]))
        );
        assert!(conflict.detail.is_empty());
    }

    #[test]
    fn account_unavailable_preserves_candidate_reasons_and_retry_delay_only() {
        let detail = json!({
            "code":"account_selection_unavailable", "retry_after_s":3, "retry_after_ms":3_000,
            "decision_id":"decision-1",
            "exclusions":[{"account_id":"account-1","reason":"runner_service_tiers_unobserved"}],
            "unrelated_internal_field":"not public"
        });
        let refusal = account_refusal(
            "account_selection_unavailable",
            "[TODO(user): retry]".into(),
            Some(&detail),
        );
        assert_eq!(refusal.detail.get("exclusions"), detail.get("exclusions"));
        assert_eq!(
            refusal.detail.get("decision_id"),
            Some(&json!("decision-1"))
        );
        assert_eq!(
            refusal.detail.get("code"),
            Some(&json!("account_selection_unavailable"))
        );
        assert_eq!(refusal.detail.get("retry_after_s"), Some(&json!(3)));
        assert_eq!(refusal.detail.get("retry_after_ms"), Some(&json!(3_000)));
        assert!(!refusal.detail.contains_key("unrelated_internal_field"));
    }
}
