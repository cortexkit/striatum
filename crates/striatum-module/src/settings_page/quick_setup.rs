//! The three questions of the first-use assistant: which plans to use, how good
//! the models must be, and how much of each plan to keep free.
//!
//! The answers become the same edits as clicks on the page. An answer that
//! equals the current one changes nothing, so somebody who only walks through
//! the questions keeps every rule, order and reserve of their own.

use std::collections::{BTreeMap, BTreeSet};

use serde::{Deserialize, Serialize};
use serde_json::{json, Number, Value};

use super::changes::{known_value, map_of, Change, Editor};
use super::draft::{path, same, Draft};
use super::rules::{state, CellState, List, Target, LISTS, PIN_ONLY};
use super::settings::{Locked, View};
use super::{ChangeProblem, Names, Refusal, Subjects, HEAD};
use crate::config_overrides::LiveConfig;
use crate::config_policy::{ConsumerLadderSource, ConsumerMode};

/// The answers the app sends. One that is left out changes nothing.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub(crate) struct QuickSetup {
    #[serde(skip_serializing_if = "BTreeMap::is_empty")]
    plans: BTreeMap<String, bool>,
    /// Kept as sent, so an unknown level is refused with its own reason.
    #[serde(skip_serializing_if = "Option::is_none")]
    level: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    keep_free: Option<Number>,
}

/// The current answers, for the settings shown.
#[derive(Debug, Clone, PartialEq, Serialize)]
pub(crate) struct Answers {
    pub plans: Vec<PlanAnswer>,
    pub level: LevelAnswer,
    pub keep_free: KeepFreeAnswer,
}

#[derive(Debug, Clone, PartialEq, Serialize)]
pub(crate) struct PlanAnswer {
    pub id: String,
    pub on: bool,
    pub locked: Option<Locked>,
}

#[derive(Debug, Clone, PartialEq, Serialize)]
pub(crate) struct LevelAnswer {
    /// Null when the scale equals no option.
    pub value: Option<Level>,
    pub options: Vec<LevelOption>,
}

#[derive(Debug, Clone, PartialEq, Serialize)]
pub(crate) struct LevelOption {
    pub value: Level,
    pub top_score: Number,
}

#[derive(Debug, Clone, PartialEq, Serialize)]
pub(crate) struct KeepFreeAnswer {
    /// Null when the plans that are on differ, or none is on.
    pub value: Option<Number>,
    pub min: u8,
    pub max: u8,
    pub locked: Option<Locked>,
}

/// How strong a model a job of difficulty 100 needs.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum Level {
    SaveQuota,
    Balanced,
    Best,
}

impl Level {
    const ALL: [Self; 3] = [Self::SaveQuota, Self::Balanced, Self::Best];

    /// The score for difficulty 100. A share of the strongest model keeps its
    /// meaning with other plans and later models; a fixed score wouldn't.
    fn top_score(self, strongest: f64) -> f64 {
        match self {
            Self::SaveQuota => (strongest * 91.0 / 100.0).round(),
            Self::Balanced => (strongest * 95.0 / 100.0).round(),
            Self::Best => strongest,
        }
    }
}

/// The most the assistant keeps free. A single plan can keep more.
const MOST_KEPT_FREE: u8 = 80;

/// A whole number is written without a fraction, as a person would.
fn number(value: f64) -> Number {
    if value.fract() == 0.0 && value.abs() < 9e15 {
        Number::from(value as i64)
    } else {
        Number::from_f64(value).expect("settings and scores are finite")
    }
}

/// The plan an order entry's model belongs to. The model id after the first
/// slash may hold more slashes.
pub(super) fn plan_of(entry: &str) -> &str {
    entry.split_once('/').map_or(entry, |(plan, _)| plan)
}

/// Whether routing may pick a model of `plan` by itself for some task. For a
/// chat a person always picks.
fn picks(config: &LiveConfig, subjects: &Subjects, names: &Names, plan: &str) -> bool {
    let picked = |target: &Target| {
        let billing = subjects.billing(target.key());
        names
            .tasks
            .iter()
            .filter(|task| *task != HEAD)
            .any(|task| state(config, target, task, billing) == CellState::Automatic)
    };
    let mut models = subjects
        .models
        .keys()
        .filter(|model| plan_of(model) == plan)
        .peekable();
    if models.peek().is_none() {
        // Its rules still decide about the models it will have.
        return picked(&Target::Plan(plan.into()));
    }
    models.any(|model| picked(&Target::Model(model.clone())))
}

/// Whether a model entry of `plan` lifts the plan's "only when named".
fn has_lifting_model(config: &LiveConfig, plan: &str) -> bool {
    config
        .model_keys()
        .filter(|key| plan_of(key) == plan)
        .filter_map(|key| config.rules_at(key))
        .any(|rules| rules.pin_only == Some(false) || rules.automatic_for.is_some())
}

/// The tasks with an order of their own in the settings that names `plan`.
fn orders_with<'a>(
    config: &'a LiveConfig,
    plan: &'a str,
) -> impl Iterator<Item = (&'a String, &'a Vec<String>, Option<ConsumerMode>)> {
    config
        .consumer_entries()
        .filter(|(task, _)| *task != HEAD)
        .filter_map(|(task, policy)| Some((task, policy.ladder.as_ref()?, policy.mode)))
        .filter(move |(_, order, _)| order.iter().any(|entry| plan_of(entry) == plan))
}

impl View<'_> {
    fn names(&self) -> Names {
        Names::known(
            self.subjects,
            &[&Draft::unedited(&self.draft.saved), self.draft],
        )
    }

    /// The order the settings give a task, also while it doesn't follow it. An
    /// order its module declares isn't one: that can't use a model which runs
    /// only when named, so switching a plan off needs no change there. A task
    /// with one fixed model has no order.
    pub(super) fn written_order(&self, task: &str) -> Option<Vec<String>> {
        let policy = self.policy(task);
        (task != HEAD
            && policy.pin.is_none()
            && policy.ladder_source == Some(ConsumerLadderSource::OperatorSettings))
        .then_some(policy.ladder)
        .flatten()
    }

    /// The written order a task follows now.
    fn followed_order(&self, task: &str) -> Option<Vec<String>> {
        self.written_order(task)
            .filter(|_| self.policy(task).mode == Some(ConsumerMode::Ladder))
    }

    /// The subscription and free plans of this computer. Whether a pay-per-use
    /// key may be used by itself is a setting of its own, never an answer here.
    fn quick_plans(&self) -> impl Iterator<Item = &String> {
        self.subjects
            .plans
            .keys()
            .filter(|plan| self.paid_automatic(plan).is_none())
    }

    /// The plans that some task uses without anybody naming a model.
    pub(super) fn plans_on(&self, names: &Names) -> BTreeSet<String> {
        let ordered: BTreeSet<String> = names
            .tasks
            .iter()
            .filter_map(|task| self.followed_order(task))
            .flatten()
            .map(|entry| plan_of(&entry).to_owned())
            .collect();
        self.quick_plans()
            .filter(|plan| {
                ordered.contains(*plan) || picks(self.draft.config(), self.subjects, names, plan)
            })
            .cloned()
            .collect()
    }

    /// Why a plan can't be switched here. Switching one off can also need edits
    /// to its models' rules and to orders.
    fn plan_lock(&self, plan: &str, on: bool) -> Option<Locked> {
        let config = self.draft.config();
        self.fleet_lock("providers")
            .or_else(|| {
                self.fleet_lock("models")
                    .filter(|_| on && has_lifting_model(config, plan))
            })
            .or_else(|| {
                self.fleet_lock("consumers")
                    .filter(|_| on && orders_with(config, plan).next().is_some())
            })
    }

    /// The option the scale stands for. Routing never holds the scale above the
    /// strongest model, so a higher number means the same as following it.
    fn level(&self, strongest: f64) -> Option<Level> {
        let Some(score) = self
            .quality_scale()
            .value
            .filter(|score| *score < strongest)
        else {
            return Some(Level::Best);
        };
        [Level::Balanced, Level::SaveQuota]
            .into_iter()
            .find(|level| level.top_score(strongest) == score)
    }

    /// The reserve that all of `plans` have.
    fn common_reserve(&self, plans: &BTreeSet<String>) -> Option<f64> {
        let mut reserves = plans.iter().map(|plan| self.keep_free(plan).value);
        let first = reserves.next()?;
        reserves.all(|reserve| reserve == first).then_some(first)
    }

    /// The current answers. `strongest` is the score of the strongest model the
    /// automatic tasks may use under these settings; without it there is no
    /// quick setup.
    pub(crate) fn quick_setup(&self, strongest: Option<f64>) -> Option<Answers> {
        let strongest = usable(strongest)?;
        let on = self.plans_on(&self.names());
        Some(Answers {
            plans: self
                .quick_plans()
                .map(|plan| PlanAnswer {
                    id: plan.clone(),
                    on: on.contains(plan),
                    locked: self.plan_lock(plan, on.contains(plan)),
                })
                .collect(),
            level: LevelAnswer {
                value: self.level(strongest),
                options: Level::ALL
                    .map(|level| LevelOption {
                        value: level,
                        top_score: number(level.top_score(strongest)),
                    })
                    .into(),
            },
            keep_free: KeepFreeAnswer {
                value: self.common_reserve(&on).map(number),
                min: 0,
                max: MOST_KEPT_FREE,
                locked: self.fleet_lock("providers"),
            },
        })
    }
}

fn usable(strongest: Option<f64>) -> Option<f64> {
    strongest.filter(|score| score.is_finite() && *score > 0.0)
}

impl Draft {
    /// The first half of a quick setup: the plans switched on and off.
    ///
    /// The levels are shares of the strongest model that is allowed once these
    /// plans are switched. So a caller finds that score for the draft returned
    /// here, and passes it to [`Self::set_level_and_reserve`] on that draft.
    pub(crate) fn switch_plans(
        &self,
        subjects: &Subjects,
        answers: &QuickSetup,
    ) -> Result<Draft, Refusal> {
        let mut draft = self.clone();
        for (plan, on) in &answers.plans {
            draft = draft.edit(subjects, |editor| editor.switch_plan(plan, *on))?;
        }
        Ok(draft)
    }

    /// The second half: the level, and the reserve of every plan that is on.
    /// A level needs `strongest`, the score [`View::quick_setup`] takes.
    pub(crate) fn set_level_and_reserve(
        &self,
        subjects: &Subjects,
        answers: &QuickSetup,
        strongest: Option<f64>,
    ) -> Result<Draft, Refusal> {
        let mut draft = self.clone();
        if let Some(level) = &answers.level {
            let level: Level = known_value(level)?;
            let strongest = usable(strongest).ok_or(ChangeProblem::CannotApply)?;
            if View::new(&draft, subjects).level(strongest) != Some(level) {
                let scale = Change::QualityScale {
                    top_score: Some(number(level.top_score(strongest))),
                };
                draft = draft.change(subjects, &scale)?;
            }
        }
        if let Some(percent) = &answers.keep_free {
            let view = View::new(&draft, subjects);
            let on = view.plans_on(&view.names());
            let wanted = percent.as_f64().ok_or(ChangeProblem::UnknownValue)?;
            if view.common_reserve(&on) == Some(wanted) {
                return Ok(draft);
            }
            if !(0.0..=f64::from(MOST_KEPT_FREE)).contains(&wanted) {
                return Err(ChangeProblem::UnknownValue.into());
            }
            for plan in on {
                let reserve = Change::KeepFree {
                    plan,
                    percent: percent.clone(),
                };
                draft = draft.change(subjects, &reserve)?;
            }
        }
        Ok(draft)
    }
}

impl Editor<'_> {
    fn is_on(&self, plan: &str) -> bool {
        self.view().plans_on(self.names).contains(plan)
    }

    fn switch_plan(&self, plan: &str, on: bool) -> Result<Draft, Refusal> {
        // A plan that only the settings name has no sign-in here. Nothing says
        // how it is billed, so it could be a pay-per-use key.
        if !self.subjects.plans.contains_key(plan) {
            return Err(ChangeProblem::UnknownPlan.into());
        }
        if self.view().paid_automatic(plan).is_some() {
            return Err(ChangeProblem::UnknownValue.into());
        }
        if self.is_on(plan) == on {
            return Ok(self.draft.clone());
        }
        self.editable("providers")?;
        if let Some(earlier) = self.take_back(plan, on) {
            return Ok(earlier);
        }
        if on {
            self.switch_on(plan)
        } else {
            self.switch_off(plan)
        }
    }

    /// The plan runs only when named, whatever its rules or its models' said
    /// before. A model somebody barred from a task stays barred.
    fn switch_off(&self, plan: &str) -> Result<Draft, Refusal> {
        let before = self.draft.config();
        let mut rules = before.rules_at(plan).cloned().unwrap_or_default();
        rules.pin_only = Some(true);
        rules.automatic_for = None;
        let mut after = before.with_rules_at(plan, rules);
        for key in self.rules().entries_below(before, plan) {
            let mut rules = before.rules_at(&key).cloned().unwrap_or_default();
            rules.pin_only = rules.pin_only.filter(|named_only| *named_only);
            rules.automatic_for = None;
            after = after.with_rules_at(&key, rules);
        }
        let next = self.write_rules(&Target::Plan(plan.into()), &after, &[], |config| {
            !has_lifting_model(config, plan) && !picks(config, self.subjects, self.names, plan)
        })?;
        next.edit(self.subjects, |editor| editor.leave_orders(plan))
    }

    /// The plan's own task rules go, and its models follow the built-in rule
    /// again. Rules on single models stay, so they can keep the plan off.
    fn switch_on(&self, plan: &str) -> Result<Draft, Refusal> {
        self.reset_rules(&Target::Plan(plan.into()), &[], |config| {
            picks(config, self.subjects, self.names, plan)
        })
    }

    /// Take the plan's models out of every order in the settings. An order may
    /// use a model that otherwise runs only when named. One left empty is
    /// removed, and its tasks choose automatically.
    fn leave_orders(&self, plan: &str) -> Result<Draft, Refusal> {
        let config = self.draft.config();
        if orders_with(config, plan).next().is_none() {
            return Ok(self.draft.clone());
        }
        self.editable("consumers")?;
        let view = self.view();
        let saved = View::new(self.saved, self.subjects);
        let own_mode = |draft: &Draft, task: &str| {
            draft
                .user
                .pointer(&path(&["consumers", task, "mode"]))
                .cloned()
        };
        // What each task with an order in the settings follows afterwards:
        // `None` when its order is left empty. A task that lost its order to
        // another plan's switch is read again, because the broader order it
        // had to be kept off may go now.
        let mut wanted: Vec<(&str, Option<Vec<String>>)> = Vec::new();
        for task in self.names.broad_first() {
            if let Some(mut order) = view.followed_order(task) {
                order.retain(|entry| plan_of(entry) != plan);
                wanted.push((task, (!order.is_empty()).then_some(order)));
            } else if saved.followed_order(task).is_some()
                && !self.owns_order(task)
                && own_mode(self.draft, task) == Some(json!("demand"))
                && own_mode(self.saved, task) != Some(json!("demand"))
            {
                wanted.push((task, None));
            }
        }
        let mut left: Result<Draft, Refusal> = Err(ChangeProblem::CannotApply.into());
        for keep_map in self.map_choices() {
            let mut user = self.draft.user.clone();
            for (task, order, mode) in orders_with(config, plan) {
                let rest: Vec<&String> = order
                    .iter()
                    .filter(|entry| plan_of(entry) != plan)
                    .collect();
                let emptied = rest.is_empty();
                let rest = (!emptied).then(|| json!(rest));
                self.put(&mut user, &["consumers", task, "ladder"], rest, keep_map);
                if emptied && mode == Some(ConsumerMode::Ladder) {
                    self.put(&mut user, &["consumers", task, "mode"], None, keep_map);
                }
            }
            for (task, order) in &wanted {
                if order.is_none() {
                    self.put(&mut user, &["consumers", task, "mode"], None, keep_map);
                }
            }
            let next = Draft::with_user(&self.draft.saved, self.draft.edits(), user)?;
            // The orders set for all computers can come back with such a model.
            if orders_with(next.config(), plan).next().is_none() {
                left = Ok(next);
                break;
            }
        }
        // A broader task or the task's module can still ask for an order, and a
        // task that keeps its order may have taken over the mode of one that
        // lost it. Broader tasks come first, so the tasks below them follow.
        wanted.into_iter().try_fold(left?, |draft, (task, order)| {
            let mode = if order.is_some() { "ladder" } else { "demand" };
            draft.edit(self.subjects, |editor| {
                editor.set(
                    &[(&["consumers", task, "mode"], Some(json!(mode)))],
                    true,
                    |view| match &order {
                        Some(_) => view.followed_order(task) == order,
                        None => view.policy(task).mode != Some(ConsumerMode::Ladder),
                    },
                )
            })
        })
    }

    /// Whether the draft gives exactly this task an order.
    fn owns_order(&self, task: &str) -> bool {
        let order = path(&["consumers", task, "ladder"]);
        self.draft.user.pointer(&order).is_some()
    }

    /// Undo the opposite switch: the settings from before it, if repeating it
    /// on them gives exactly this draft.
    ///
    /// Switching a plan off drops rules and shortens orders, and switching one
    /// on drops the plan's rules. Without this step, off and on again would lose
    /// them for good, although the person only took back a click. If anything the
    /// switch wrote was changed since, there is nothing to take back.
    fn take_back(&self, plan: &str, on: bool) -> Option<Draft> {
        let saved = &self.saved.user;
        let mut user = self.draft.user.clone();
        let mut restore = |keys: &[&str]| {
            self.put(&mut user, keys, saved.pointer(&path(keys)).cloned(), false);
        };
        let mut entries = self.rules().entries_below(self.draft.config(), plan);
        entries.push(plan.into());
        for key in &entries {
            restore(&[map_of(key), key, PIN_ONLY]);
            for list in LISTS {
                // Switching off touches no other list, so a later change to one
                // of those is kept.
                if !on || list == List::AutomaticFor {
                    restore(&[map_of(key), key, list.field()]);
                }
            }
        }
        let mut attempts = vec![user];
        if on {
            self.restore_orders(&mut attempts[0], plan);
            // A task without a mode may have lost it with its order, or somebody
            // chose "automatic" for it. The check below tells which.
            let mut with_modes = attempts[0].clone();
            self.restore_modes(&mut with_modes, plan);
            attempts.insert(0, with_modes);
        }
        attempts.into_iter().find_map(|user| {
            let earlier = Draft::with_user(&self.draft.saved, self.draft.edits(), user).ok()?;
            let again = earlier.edit(self.subjects, |editor| {
                if editor.is_on(plan) != on {
                    Err(ChangeProblem::CannotApply.into())
                } else if on {
                    editor.switch_off(plan)
                } else {
                    editor.switch_on(plan)
                }
            });
            again
                .is_ok_and(|again| same(&again.user, &self.draft.user))
                .then_some(earlier)
        })
    }

    /// Put the plan's models back where they are in the saved orders. Models of
    /// other plans that left since stay out.
    fn restore_orders(&self, user: &mut Value, plan: &str) {
        for (task, order, _) in orders_with(self.saved.config(), plan) {
            let keys = ["consumers", task, "ladder"];
            let now = self.draft.user.pointer(&path(&keys));
            let now = now.and_then(Value::as_array);
            let order: Vec<&String> = order
                .iter()
                .filter(|entry| {
                    plan_of(entry) == plan || now.is_some_and(|now| now.contains(&json!(entry)))
                })
                .collect();
            self.put(user, &keys, Some(json!(order)), false);
        }
    }

    /// Give the tasks that followed a saved order their saved mode back, except
    /// where somebody chose "automatic" for a task that still has its order.
    fn restore_modes(&self, user: &mut Value, plan: &str) {
        let (saved, view) = (View::new(self.saved, self.subjects), self.view());
        let lost: BTreeSet<&String> = orders_with(self.saved.config(), plan)
            .map(|(task, ..)| task)
            .filter(|task| !self.owns_order(task))
            .collect();
        for task in &self.names.tasks {
            let restored = lost.contains(task)
                || saved.followed_order(task).is_some_and(|order| {
                    let left = view.written_order(task).unwrap_or_default();
                    // Other plans that are still off can have emptied it too.
                    view.followed_order(task).is_some()
                        || (order.iter().any(|entry| plan_of(entry) == plan)
                            && !order.iter().any(|entry| left.contains(entry)))
                });
            if restored {
                let keys = ["consumers", task, "mode"];
                let mode = self.saved.user.pointer(&path(&keys)).cloned();
                self.put(user, &keys, mode, false);
            }
        }
    }
}
