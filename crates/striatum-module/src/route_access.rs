//! Which callers may use each operation that routing serves.
//!
//! [`RULES`] is the only such list. The request loop asks [`refusal`] before
//! it hands a request to a handler, so a refused call reads and changes
//! nothing. A rule that needs more than the caller and one named decision
//! stays in its handler, and the row says which rule that is.
//!
//! A flow's route is turned away earlier, by
//! [`crate::diagnostics_findings::flow_route_refusal`].
//! Personal routes take a separate path before any managed request work.

use cortexkit_role_routing::{errors::Refusal, ops};
use serde_json::Value;
use subc_protocol::ErrorBody;

use crate::storage_answers::StoreFailure;
use crate::{account_selection, diagnostics_findings, routing_v1};
use routing_v1::{personal_model, Caller, Deps};

/// Agent Coordination: it selects for its agents' work and still reports some
/// outcomes, cooldowns and usage through the older operations.
const COORDINATION: &str = "prefrontal";
/// The model pickers' module.
const PICKERS: &str = "occipital";
const PERSONAL_OWNER: &str = "thalamus-harness";

/// Who may use an operation.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Callers {
    /// Every bound caller. The contract opens the operation to all, and its
    /// answer names no person.
    Anyone,
    /// The handler decides, by the rule given here.
    Handler(&'static str),
    /// The person at this computer or on a paired device; never an agent.
    Person,
    /// One module, under whatever scope its route is bound.
    Module(&'static str),
    /// One module, or the person.
    ModuleOrPerson(&'static str),
    /// Any module on a route of its own, and the person. A runner and the module
    /// given here also pass under a scope, because they ask on the route of the
    /// work they do. Any other scoped route is an agent's, opened directly or
    /// passed on by a module.
    ModulesOrPerson(&'static str),
    /// A runner. A module that routing hasn't read yet is asked to come back.
    Runner,
    /// One module, for a decision that it selected itself.
    SelectingModule(&'static str),
    /// The module that selected the decision the request names, or the person.
    SelectorOrPerson,
    /// The harness itself, opening a personal scope it owns.
    PersonalOwner,
}

pub(crate) struct Rule {
    pub operation: &'static str,
    pub callers: Callers,
    /// The rule for the operation's older request shape, where it has one.
    pub older_shape: Option<Callers>,
}

const fn rule(operation: &'static str, callers: Callers) -> Rule {
    Rule {
        operation,
        callers,
        older_shape: None,
    }
}

const fn two_shapes(operation: &'static str, callers: Callers, older_shape: Callers) -> Rule {
    Rule {
        operation,
        callers,
        older_shape: Some(older_shape),
    }
}

const CONSUMER_OWNER: Callers =
    Callers::Handler("a caller that may select for the consumer the request names");
const SELECTING_CALLER: Callers =
    Callers::Handler("the caller that selected the decision the request names");
const DECLARING_ENGINE: Callers =
    Callers::Handler("the module that declares the engine the request reports on");
const SETTINGS_SCREEN: Callers =
    Callers::Handler("the person's settings screen on this computer, not a paired device");
const ACCOUNT_USER: Callers = Callers::Handler(
    "an effective runner, or a current head session of a module that hosts agents",
);

pub(crate) const RULES: &[Rule] = &[
    rule(personal_model::OP, Callers::PersonalOwner),
    rule(ops::ROLE_DESCRIBE, Callers::Anyone),
    rule(ops::ROUTE_SELECT, CONSUMER_OWNER),
    rule(ops::ROUTE_SELECT_PANEL, CONSUMER_OWNER),
    rule(ops::ROUTE_SELECT_ENGINE, CONSUMER_OWNER),
    rule(ops::ROUTE_CONSUMER_MODELS, CONSUMER_OWNER),
    rule(ops::ROUTE_MEDIA_CHOICES, CONSUMER_OWNER),
    rule(ops::ROUTE_PINNABLE_MODELS, CONSUMER_OWNER),
    rule(ops::ROUTE_REPORT, SELECTING_CALLER),
    rule(ops::ROUTE_BUDGET_QUOTE, SELECTING_CALLER),
    two_shapes(
        ops::ROUTE_EXPLAIN,
        SELECTING_CALLER,
        Callers::SelectorOrPerson,
    ),
    rule(ops::ROUTE_ENGINE_REPORT, DECLARING_ENGINE),
    rule(ops::ROUTE_ENGINE_EVAL, DECLARING_ENGINE),
    two_shapes(ops::ROUTE_ACCOUNT_FOR, ACCOUNT_USER, Callers::Runner),
    two_shapes(ops::ROUTE_ACCOUNT_OBSERVE, ACCOUNT_USER, Callers::Runner),
    // Besides freeing an admission that was never sent, this is the only
    // request that withdraws the spending card of a run that was cancelled
    // before it got an admission. Hardly anybody sends it, but nothing else
    // closes such a card. The handler touches the caller's own runs only.
    rule(account_selection::ACCOUNT_RELEASE_OP, Callers::Runner),
    // Runners ask before they warm a prompt cache, and Agent Coordination before
    // it resumes a waiting worker. The answer says how full a named account is
    // and which of its logins need attention, which no agent has to know.
    rule(
        ops::ROUTE_ACCOUNT_STATUS,
        Callers::ModulesOrPerson(COORDINATION),
    ),
    rule(ops::ROUTE_HEAD_CHOICES, Callers::Anyone),
    rule(
        ops::ROUTE_POOL_BLOCK,
        Callers::Handler("Agent Coordination or an enrolled model runner, on its own connection"),
    ),
    rule(
        diagnostics_findings::OP,
        Callers::Handler(
            "a head session of a module that hosts agents, or a flow its owner approved",
        ),
    ),
    rule(
        crate::ROUTE_ACCOUNT_CHOICES_OP,
        Callers::Handler("the person at this computer or on a paired device"),
    ),
    rule(crate::ROUTE_LADDER_CHOICES_OP, SETTINGS_SCREEN),
    rule(crate::ROUTE_SETTINGS_PAGE_OP, SETTINGS_SCREEN),
    rule(crate::ROUTE_SETTINGS_SIMULATE_OP, SETTINGS_SCREEN),
    rule(crate::ROUTE_WHAT_IF_OP, Callers::Person),
    // Lifting a block sends the next request back to an account or a model
    // that the provider refused, and that request can cost money.
    rule(crate::ROUTE_CLEAR_CREDENTIAL_FENCES_OP, Callers::Person),
    rule(crate::ROUTE_CLEAR_COOLDOWN_OP, Callers::Person),
    rule(
        crate::ROUTE_CATALOG_TARGETS_OP,
        Callers::ModuleOrPerson(PICKERS),
    ),
    rule(
        crate::ROUTE_SET_DECISION_OUTCOME_OP,
        Callers::SelectingModule(COORDINATION),
    ),
    rule(crate::ROUTE_RECORD_USAGE_OP, Callers::Module(COORDINATION)),
    rule(
        crate::ROUTE_RECORD_COOLDOWN_OP,
        Callers::Module(COORDINATION),
    ),
];

/// Authorize the private lane without opening any managed dependencies.
pub(crate) fn personal_project<'a>(
    operation: Option<&str>,
    caller: &'a Caller,
) -> Result<Option<&'a str>, ErrorBody> {
    match operation {
        Some(personal_model::OP) => {
            if let Some(scope) = &caller.scope_authority {
                if scope.personal
                    && caller.own
                    && caller.attested_module() == Some(PERSONAL_OWNER)
                    && scope.owner == caller.principal
                    && caller.binding_is_current()
                {
                    return Ok(scope.project_id.as_deref());
                }
            }
            Err(ErrorBody::new(
                "not_permitted",
                "only the verified harness may use its own personal model route",
            ))
        }
        Some(operation) if crate::handles(operation) => Err(ErrorBody::new(
            "not_permitted",
            "managed operations are not served on personal routes",
        )),
        Some(_) => Err(ErrorBody::new("unknown_method", "unknown routing method")),
        None => Err(ErrorBody::new("invalid_request", "invalid routing request")),
    }
}

/// Why this caller may not send this request, or `None` to serve it. An
/// operation that routing doesn't serve has no rule; its handler answers
/// `unknown_method`.
pub(crate) fn refusal(
    operation: &str,
    request: &Value,
    caller: &Caller,
    deps: &Deps<'_>,
) -> Option<ErrorBody> {
    let Some(rule) = RULES.iter().find(|rule| rule.operation == operation) else {
        // An operation added without a rule stays closed.
        return crate::handles(operation)
            .then(|| not_permitted(operation, "a caller named in its access rule", caller));
    };
    let callers = rule
        .older_shape
        .filter(|_| !routing_v1::claims_request(request))
        .unwrap_or(rule.callers);
    match callers {
        Callers::Anyone | Callers::Handler(_) => None,
        Callers::PersonalOwner => personal_project(Some(operation), caller).err(),
        Callers::Person => (!caller.is_person()).then(|| {
            not_permitted(
                operation,
                "the person at this computer or on a paired device",
                caller,
            )
        }),
        Callers::Module(module) => {
            (!is_module(caller, module)).then(|| not_permitted(operation, module, caller))
        }
        Callers::ModuleOrPerson(module) => (!is_module(caller, module) && !caller.is_person())
            .then(|| not_permitted(operation, &format!("{module} and the person"), caller)),
        Callers::ModulesOrPerson(module)
            if caller.is_person()
                || is_module(caller, module)
                || (caller.scope_authority.is_none()
                    && caller.binding_is_current()
                    && caller.attested_module().is_some()) =>
        {
            None
        }
        Callers::Runner | Callers::ModulesOrPerson(_) => {
            routing_v1::accounts::require_runner(caller, deps)
                .err()
                .map(error_body)
        }
        Callers::SelectingModule(module) if !is_module(caller, module) => {
            Some(not_permitted(operation, module, caller))
        }
        Callers::SelectorOrPerson if caller.is_person() => None,
        Callers::SelectingModule(_) | Callers::SelectorOrPerson => {
            foreign_decision(operation, &request["params"], caller, deps)
        }
    }
}

fn is_module(caller: &Caller, module: &str) -> bool {
    caller.binding_is_current() && caller.attested_module() == Some(module)
}

/// The refusal for a decision that the calling module didn't select. A
/// decision that doesn't exist, or whose selection is no longer kept, gets the
/// same answer, so a caller can't find out which ids exist. The module is
/// compared, not its connection: a module selects on a route of one project
/// and may ask later on another, or after a restart.
fn foreign_decision(
    operation: &str,
    params: &Value,
    caller: &Caller,
    deps: &Deps<'_>,
) -> Option<ErrorBody> {
    let named = if operation == crate::ROUTE_SET_DECISION_OUTCOME_OP {
        Ok(crate::reported_decision(params))
    } else {
        crate::explained_decision(params, deps.store)
    };
    let selected = named.and_then(|named| {
        // The handler refuses a request that names no decision.
        let Some(decision_id) = named else {
            return Ok(true);
        };
        Ok(deps
            .store
            .v1_decision(&decision_id)?
            .is_some_and(|decision| {
                caller.binding_is_current()
                    && caller.attested_module().is_some()
                    && decision.principal == caller.principal
            }))
    });
    match selected {
        Ok(true) => None,
        Ok(false) => Some(error_body(Refusal::unknown_decision())),
        Err(error) => Some(StoreFailure::from(error).within(operation).body()),
    }
}

fn not_permitted(operation: &str, served: &str, caller: &Caller) -> ErrorBody {
    ErrorBody::new(
        "not_permitted",
        format!(
            "{operation} is served only to {served}; this route belongs to '{}'",
            caller.principal
        ),
    )
}

fn error_body(refusal: Refusal) -> ErrorBody {
    ErrorBody {
        code: refusal.code.as_str().to_owned(),
        message: refusal.message,
        detail: Some(Value::Object(refusal.detail)),
    }
}
