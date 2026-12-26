//! Whether tasks may use a key with a price per use by themselves, and whether
//! anybody has answered that yet.
//!
//! Without an answer the built-in rule lets such a key run only when somebody
//! names its model. Then a person who has no other key can chat, but every task
//! is refused. The settings page asks about it, and a refused job names it.
//! Both use [`waits_for_answer`], so they can't disagree about what is open.

use std::collections::BTreeSet;

use serde::Serialize;

use super::quick_setup::{picked, plan_of};
use super::rules::Target;
use super::settings::{Locked, View};
use super::{Billing, Names, HEAD};
use crate::config_overrides::LiveConfig;
use striatum_core::billing::RouteBilling;

/// The open question, for the settings shown.
#[derive(Debug, Clone, PartialEq, Serialize)]
pub(crate) struct PaidChoice {
    pub plans: Vec<OpenPlan>,
    /// Nothing else may take a job of any task by itself.
    pub jobs_refused: bool,
}

#[derive(Debug, Clone, PartialEq, Serialize)]
pub(crate) struct OpenPlan {
    pub id: String,
    pub locked: Option<Locked>,
}

/// A model that runs here and that a task may pick once its rules allow it.
#[derive(Debug, Clone, Copy)]
pub(crate) struct Pickable<'a> {
    pub id: &'a str,
    /// It runs without a login, so it may have no plan here.
    pub keyless: bool,
}

/// Whether the page asks because of `task`. A person picks the model of a chat.
/// Classification alone opens no question, because a person may never use it:
/// a refused classification job names the key when there is one to decide about.
fn concerns(task: &str) -> bool {
    task != HEAD && !crate::routing_v1::classifier::matches_consumer(task)
}

/// Whether the settings say if tasks may use `plan` by themselves. An empty
/// `automatic_for` is an answer, too: nobody may. So is a rule for one model,
/// because whoever wrote it knows that these rules exist. A rule for a model
/// that costs nothing says nothing about paying, so `free` tells those apart.
fn decided(config: &LiveConfig, plan: &str, free: &dyn Fn(&str) -> bool) -> bool {
    config
        .rules_at(plan)
        .into_iter()
        .chain(
            config
                .model_keys()
                .filter(|key| plan_of(key) == plan && !free(key))
                .filter_map(|key| config.rules_at(key)),
        )
        .any(|rules| rules.pin_only.is_some() || rules.automatic_for.is_some())
}

/// Whether `task` can't pick `route` by itself only because nobody has decided
/// about its plan. A "yes" would allow it; any other rule that keeps the task
/// from the route would still do so afterwards.
pub(crate) fn waits_for_answer(
    config: &LiveConfig,
    task: &str,
    route: &str,
    billing: &Billing,
    free: &dyn Fn(&str) -> bool,
) -> bool {
    task != HEAD
        && !billing.free
        && !config.route_allowed_on_plane(
            task,
            route,
            false,
            billing.cost(),
            billing.key_plan_covered,
        )
        && config.route_allowed(task, route, false)
        && !decided(config, plan_of(route), free)
}

/// Whether the settings hold the answer "no" for exactly this plan.
fn declined(config: &LiveConfig, plan: &str) -> bool {
    config
        .rules_at(plan)
        .and_then(|rules| rules.automatic_for.as_ref())
        .is_some_and(Vec::is_empty)
}

impl View<'_> {
    /// The question for these settings, or `None` when there is nothing to ask.
    /// `tasks` are the tasks that run chat models.
    pub(crate) fn paid_choice<'t>(
        &self,
        tasks: impl Iterator<Item = &'t str>,
        models: &[Pickable<'_>],
    ) -> Option<PaidChoice> {
        let config = self.draft.config();
        let tasks: BTreeSet<String> = tasks
            .filter(|task| concerns(task))
            .map(str::to_owned)
            .collect();
        let free = |model: &str| self.subjects.billing(model).free;
        let open: BTreeSet<&str> = models
            .iter()
            .filter(|model| self.paid_automatic(plan_of(model.id)).is_some())
            .filter(|model| {
                let billing = self.subjects.billing(model.id);
                tasks
                    .iter()
                    .any(|task| waits_for_answer(config, task, model.id, billing, &free))
            })
            .map(|model| plan_of(model.id))
            .collect();
        if open.is_empty() {
            return None;
        }
        let names = Names {
            all: tasks.clone(),
            tasks,
        };
        let covers_jobs =
            |plan: &String| self.subjects.billing(plan).plan_class != Some(RouteBilling::Free);
        if self.plans_on(&names).iter().any(covers_jobs) {
            // A subscription does the work, also while its quota is used up.
            return None;
        }
        let ordered = self.ordered_plans(&names);
        let jobs_refused = !models
            .iter()
            .filter(|model| model.keyless || !open.contains(plan_of(model.id)))
            .any(|model| {
                ordered.contains(plan_of(model.id))
                    || picked(
                        config,
                        self.subjects,
                        &names,
                        &Target::Model(model.id.to_owned()),
                    )
            });
        Some(PaidChoice {
            plans: open
                .into_iter()
                .map(|plan| OpenPlan {
                    id: plan.to_owned(),
                    locked: self.fleet_lock("providers"),
                })
                .collect(),
            jobs_refused,
        })
    }

    /// The answer "no" of a pay-per-use plan as `changes.settings` names it:
    /// `(before, after)` where it differs from `saved`. A "yes" is a changed
    /// `paid_automatic`, and that already says what happened to the plan.
    pub(super) fn declined_since(
        &self,
        saved: &View<'_>,
        plan: &str,
    ) -> Option<(Option<bool>, Option<bool>)> {
        let now = self.paid_automatic(plan)?;
        if saved.paid_automatic(plan)?.value != now.value {
            return None;
        }
        let config = self.draft.config();
        let free = |model: &str| self.subjects.billing(model).free;
        match (declined(saved.draft.config(), plan), declined(config, plan)) {
            (false, true) => Some((None, Some(false))),
            // Without this, taking the answer back would change nothing the
            // reply names.
            (true, false) if !decided(config, plan, &free) => Some((Some(false), None)),
            _ => None,
        }
    }
}
