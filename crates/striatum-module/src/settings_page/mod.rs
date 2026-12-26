//! Turns what a person did on the routing settings page into settings edits.
//!
//! The app sends a click as a [`Change`] together with the edits it already
//! holds. Routing applies both to the user settings it holds, checks the result
//! as `config.review` would, and returns the complete list of edits. Nothing in
//! this module publishes settings or keeps a draft between calls.

use std::collections::{BTreeMap, BTreeSet};

use serde::{Deserialize, Serialize};
use striatum_core::billing::BillingPlane;
use subc_protocol::ErrorBody;

use crate::config_overrides::RouteCost;

mod changes;
mod draft;
mod effects;
mod paid_choice;
mod quick_setup;
mod request;
mod rules;
mod saved;
mod settings;

pub(crate) use changes::Change;
pub(crate) use draft::{Draft, Edit};
pub(crate) use paid_choice::{waits_for_answer, PaidChoice, Pickable};
pub(crate) use request::open_draft;
pub(crate) use rules::{Cell, CellState, Target};
pub(crate) use saved::{held, hold, hold_nothing};
pub(crate) use settings::{panel_classes, Choice, Locked, Setting, Source, SpeedException, View};
pub(crate) use {
    effects::{Changes, Warning},
    quick_setup::Answers,
};

#[cfg(test)]
use saved::Saved;

#[cfg(test)]
mod changes_tests;
#[cfg(test)]
mod draft_tests;
#[cfg(test)]
mod paid_choice_tests;
#[cfg(test)]
mod property_tests;
#[cfg(test)]
mod quick_setup_tests;
#[cfg(test)]
pub(crate) mod test_support_tests;

/// The settings a draft was made from. `digest` is null when this computer has
/// no user settings file.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Base {
    pub generation: u64,
    pub digest: Option<String>,
}

/// How requests to one provider or model are billed, as selection reads it from
/// the model's facts and the credentials that serve it.
#[derive(Debug, Clone, Default)]
pub(crate) struct Billing {
    pub plane: Option<BillingPlane>,
    pub key_plan_covered: bool,
    /// The model costs nothing, or every model of the plan does.
    pub free: bool,
    /// The live settings page classifies plans across their runnable models.
    pub plan_class: Option<striatum_core::billing::RouteBilling>,
}

impl Billing {
    pub(crate) fn cost(&self) -> RouteCost {
        if self.free {
            RouteCost::Free
        } else {
            self.plane.as_ref().into()
        }
    }
}

/// What the settings can't tell about the tasks, models and plans on the page.
#[derive(Debug, Clone, Default)]
pub(crate) struct Subjects {
    /// Every registered consumer, with the ladder its module declares for it.
    pub tasks: BTreeMap<String, Option<Vec<String>>>,
    /// Models by `provider/model`.
    pub models: BTreeMap<String, Billing>,
    /// Plans by provider id.
    pub plans: BTreeMap<String, Billing>,
    /// The plans whose quota Usage Limits never read. While a share of such a
    /// plan is kept free, it does no background work at all, because nobody can
    /// tell whether that share is still there.
    pub unread: BTreeSet<String>,
}

/// Why a list of edits can't be used as a draft.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum EditProblem {
    /// The edit is for another module.
    WrongModule,
    /// The edit is for another layer, or names a workspace or project.
    WrongScope,
    /// The edit needs exactly one of `set` or `remove: true`.
    WrongAction,
    /// The path isn't a JSON pointer to an object member.
    InvalidPath,
    /// The path equals or contains the path of another edit.
    OverlappingPaths,
    /// The settings file can't be edited at this path.
    NotEditable,
    /// The edited settings break a rule that `config.review` checks.
    SettingsRefused,
}

/// Why a change is refused.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum ChangeProblem {
    /// The change isn't one of the kinds the page can send, or a field is
    /// missing or has the wrong type.
    Malformed,
    /// No registered task, and no task named in the settings, has this name.
    UnknownTask,
    /// Neither this computer nor the settings know this model.
    UnknownModel,
    /// Neither this computer nor the settings know this plan.
    UnknownPlan,
    /// This task has no panel of this class.
    UnknownClass,
    /// The value isn't one of those the setting accepts.
    UnknownValue,
    /// A person picks the model in the chat, so routing can't pick it.
    ChosenInChat,
    /// This task has only one way to choose its models.
    NoChoice,
    /// The setting's value was set for all computers.
    SetForAllComputers,
    /// The order has no entries.
    OrderEmpty,
    /// An entry of the order isn't `provider/model` or `provider/model:variant`.
    OrderInvalid,
    /// The settings name one fixed model for this task (`pin`).
    FixedModel,
    /// The plan's own list of models leaves this model out.
    NotInPlan,
    /// The rule belongs to a broader task that would lose its own state.
    BroaderTask,
    /// A model with its own rules can't follow the plan or keep its state.
    ModelRules,
    /// Only a model can inherit; nothing is broader than a plan.
    NothingToInherit,
    /// The plan isn't pay-per-use, so there is no paid use to decide about.
    NotPaid,
    /// A panel seats one to eight models, and at least one more than its
    /// additional models.
    SeatsOutOfRange,
    /// No edit gives the requested state.
    CannotApply,
    /// The edited settings break a rule that `config.review` checks.
    SettingsRefused,
}

/// A refused draft or change. The app keeps the edits it had.
#[derive(Debug, Clone, PartialEq)]
pub(crate) enum Refusal {
    /// No settings view was applied yet.
    NotReady,
    /// The settings that apply can't be edited from the page, and waiting
    /// doesn't change that.
    NotEditable,
    /// No settings view was applied, because routing can't use the one it has.
    SettingsNotUsable(crate::managed_settings::Problem),
    /// The draft was made from other settings than the ones held now.
    SettingsChanged { base: Base },
    InvalidEdits {
        reason: EditProblem,
        path: String,
        /// The review's own words, for `settings_refused` and `not_editable`.
        reasons: Vec<String>,
    },
    InvalidChange {
        reason: ChangeProblem,
        reasons: Vec<String>,
    },
}

impl From<ChangeProblem> for Refusal {
    fn from(reason: ChangeProblem) -> Self {
        Self::InvalidChange {
            reason,
            reasons: Vec::new(),
        }
    }
}

impl From<Refusal> for ErrorBody {
    fn from(refusal: Refusal) -> Self {
        let (code, message, detail) = match refusal {
            Refusal::SettingsNotUsable(problem) => {
                let mut body = ErrorBody::new("routing_not_ready", problem.refusal());
                body.detail = Some(serde_json::json!({
                    "retryable": true,
                    "retry_after_ms": crate::managed_settings::RETRY_AFTER_S * 1000,
                    "cause": "settings_not_usable",
                }));
                return body;
            }
            Refusal::NotReady => (
                "routing_not_ready",
                "Routing is still waiting for its settings. Try again in a second.",
                serde_json::json!({"retryable": true, "retry_after_ms": 1000}),
            ),
            Refusal::NotEditable => (
                "settings_not_editable",
                "The CortexKit service isn't managing routing's settings, so this page can't show or change them. Routing works with the settings file as it is. Change the file itself, or run `ck config status` to see what's wrong, then restart CortexKit.",
                serde_json::json!({"retryable": false}),
            ),
            Refusal::SettingsChanged { base } => (
                "settings_changed",
                "The routing settings changed since these edits were made.",
                serde_json::json!({ "base": base }),
            ),
            Refusal::InvalidEdits {
                reason,
                path,
                reasons,
            } => (
                "invalid_edits",
                "These edits can't be applied to the routing settings.",
                serde_json::json!({"reason": reason, "path": path, "reasons": reasons}),
            ),
            Refusal::InvalidChange { reason, reasons } => (
                "invalid_change",
                "Routing can't make this change.",
                serde_json::json!({"reason": reason, "reasons": reasons}),
            ),
        };
        let mut body = ErrorBody::new(code, message);
        body.detail = Some(detail);
        body
    }
}

/// The task a person's own chats run as. Its model is picked in the chat, so
/// rules only decide whether the chat picker lists a model.
pub(crate) const HEAD: &str = "head";

/// Task names a rule can be read or written for.
struct Names {
    /// Tasks somebody can request.
    tasks: BTreeSet<String>,
    /// `tasks` and the group names that only appear in settings.
    all: BTreeSet<String>,
}

impl Names {
    /// The registered consumers, the names the settings use, and the head.
    ///
    /// A name that only appears in a rule list or a priority, while other
    /// names lie below it, is a group: nobody requests it, so a rule for the
    /// whole group may be replaced by rules for its members.
    fn known(subjects: &Subjects, drafts: &[&Draft]) -> Self {
        let mut tasks: BTreeSet<String> = subjects.tasks.keys().cloned().collect();
        tasks.insert(HEAD.into());
        let mut listed = BTreeSet::new();
        for draft in drafts {
            let config = draft.config();
            tasks.extend(config.consumer_entries().map(|(name, _)| name.clone()));
            listed.extend(config.consumer_priorities().into_keys());
            for key in config.provider_keys().chain(config.model_keys()) {
                let rules = config.rules_at(key).expect("the key was just listed");
                for list in rules::LISTS {
                    listed.extend(list.of(rules).into_iter().flatten().cloned());
                }
            }
        }
        let all: BTreeSet<String> = tasks.union(&listed).cloned().collect();
        tasks.extend(
            listed
                .into_iter()
                .filter(|name| !all.iter().any(|other| below(other, name))),
        );
        Self { tasks, all }
    }

    /// Every name, broader names before the names below them.
    fn broad_first(&self) -> Vec<&str> {
        let mut names: Vec<&str> = self.all.iter().map(String::as_str).collect();
        names.sort_by_key(|name| (name.len(), *name));
        names
    }
}

/// Whether `name` is a dotted child of `parent`, at any depth.
fn below(name: &str, parent: &str) -> bool {
    name != parent && crate::config_policy::consumer_matches(parent, name)
}
