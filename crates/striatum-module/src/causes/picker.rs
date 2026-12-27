//! Facts established by the model picker's empty-result decision.

use cortexkit_causes::{Causes, StaticCauseDefinition as Definition, StaticValueSpec, Value};
use cortexkit_role_routing::head_choices::EmptyReason;

use super::{common, local_cause, merge};

const MODULE: StaticValueSpec = StaticValueSpec::thing("module", "module").optional();
const MODEL_LIST_PENDING: Definition = Definition::new(
    "model_list_pending",
    "wait",
    "The runner is still preparing its list.",
)
.with_values(&[MODULE]);
const PROGRAM_MISSING: Definition = Definition::new(
    "program_missing",
    "not_found",
    "The selected chat program is not installed. Install it or choose another one.",
)
.with_values(&[MODULE]);
const PROGRAM_DISABLED: Definition = Definition::new(
    "program_disabled",
    "settings",
    "The chat program is turned off. Enable it or choose another program.",
)
.with_values(&[MODULE]);
const MODEL_CHOICE_DISABLED: Definition = Definition::new(
    "model_choice_disabled",
    "settings",
    "Settings exclude the choices that would otherwise be available. Review the settings.",
);
const NO_MATCHING_LOGIN: Definition = Definition::new(
    "no_matching_login",
    "sign_in",
    "No available login works with the selected program and models.",
)
.with_values(&[StaticValueSpec::thing("provider", "provider").optional()]);

pub(super) const DEFINITIONS: &[Definition] = &[
    MODEL_LIST_PENDING,
    PROGRAM_MISSING,
    PROGRAM_DISABLED,
    MODEL_CHOICE_DISABLED,
    NO_MATCHING_LOGIN,
];

pub(crate) fn for_reason(reason: &EmptyReason, module: &str, withheld: &[&str]) -> Option<Causes> {
    if matches!(reason, EmptyReason::KeysWithheld) {
        return merge(
            withheld.iter().copied().filter_map(common::keys_withheld),
            None,
        );
    }
    let (definition, runner) = match reason {
        EmptyReason::ListPending => (&MODEL_LIST_PENDING, Some(module)),
        EmptyReason::ProgramNotInstalled => (&PROGRAM_MISSING, Some(module)),
        EmptyReason::ProgramSwitchedOff => (&PROGRAM_DISABLED, Some(module)),
        EmptyReason::SwitchedOff => (&MODEL_CHOICE_DISABLED, None),
        EmptyReason::NoLoginFits => (&NO_MATCHING_LOGIN, None),
        _ => return None,
    };
    let entry = local_cause(
        definition,
        runner.map(|module| (MODULE.name, Value::thing(module))),
    )
    .or_else(|| runner.and_then(|_| local_cause(definition, [])));
    merge(entry, None)
}
