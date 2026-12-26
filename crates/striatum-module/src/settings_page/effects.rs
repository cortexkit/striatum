//! What a draft changes compared with the saved settings.

use std::collections::{BTreeMap, BTreeSet};

use serde::Serialize;
use serde_json::{json, Value};

use super::draft::{difference, is_page_field, keys, path, Draft};
use super::quick_setup::plan_of;
use super::rules::{shown, state, CellState, Target, LISTS};
use super::{below, Names, Subjects, View};

/// The parts of the reply's `changes` that follow from the settings alone.
#[derive(Debug, Clone, PartialEq, Serialize)]
pub(crate) struct Changes {
    /// Every cell whose state differs, whichever edit caused it.
    pub rules: Vec<RuleEffect>,
    pub settings: Vec<Value>,
    /// Settings the page doesn't show itself.
    pub other: Vec<OtherEffect>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub warnings: Vec<Warning>,
}

#[derive(Debug, Clone, PartialEq, Serialize)]
pub(crate) struct RuleEffect {
    /// Always `rule`, the kind of change that sets a cell.
    pub kind: &'static str,
    pub target: Target,
    pub task: String,
    pub before: CellState,
    pub after: CellState,
}

#[derive(Debug, Clone, PartialEq, Serialize)]
pub(crate) struct OtherEffect {
    pub path: String,
    /// The value that applied before, or null when nothing sets one.
    pub before: Value,
    pub after: Value,
}

#[derive(Debug, Clone, PartialEq, Serialize)]
#[serde(tag = "code", rename_all = "snake_case")]
pub(crate) enum Warning {
    /// A rule for a whole group was replaced by rules for its known tasks, so
    /// a task installed later isn't covered.
    RuleSplit { target: Target, task: String },
    /// Models left this task's order because their plan was switched off.
    OrderChanged { task: String },
    /// The quick setup asked for a share kept free, and this plan stays at 0.
    KeepFreeLeftOut {
        plan: String,
        reason: KeepFreeProblem,
    },
    UsesPaidKey {
        task: String,
        plan: String,
        jobs: u64,
        percent: f64,
    },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum KeepFreeProblem {
    /// Usage Limits never read this plan's quota.
    NoQuotaReading,
}

impl Draft {
    /// The effects of the whole draft, not of the last change. Only the plans
    /// that a quick setup left out are known just for the request that asked.
    pub(crate) fn changes(&self, subjects: &Subjects) -> Changes {
        let saved = Draft::unedited(&self.saved);
        let names = Names::known(subjects, &[&saved, self]);
        let mut warnings = orders(&saved, self, subjects, &names);
        warnings.extend(splits(&saved, self));
        warnings.extend(
            self.kept_at_zero
                .iter()
                .map(|plan| Warning::KeepFreeLeftOut {
                    plan: plan.clone(),
                    reason: KeepFreeProblem::NoQuotaReading,
                }),
        );
        Changes {
            rules: rules(&saved, self, subjects, &names),
            settings: settings(&saved, self, subjects, &names),
            other: other(&saved, self),
            warnings,
        }
    }
}

fn settings(saved: &Draft, draft: &Draft, subjects: &Subjects, names: &Names) -> Vec<Value> {
    let (a, b) = (View::new(saved, subjects), View::new(draft, subjects));
    let mut effects = Vec::new();
    let mut record = |kind, subject: Value, before: Value, after: Value| {
        if before != after {
            let mut effect = subject
                .as_object()
                .expect("effect identifiers are members")
                .clone();
            effect.extend([
                ("kind".into(), json!(kind)),
                ("before".into(), before),
                ("after".into(), after),
            ]);
            effects.push(Value::Object(effect));
        }
    };
    record(
        "quality_scale",
        json!({}),
        json!(a.quality_scale().value),
        json!(b.quality_scale().value),
    );
    record(
        "paid_keys",
        json!({}),
        json!(a.paid_keys().value),
        json!(b.paid_keys().value),
    );
    record(
        "strategy",
        json!({"plan": null}),
        json!(a.strategy(None).value),
        json!(b.strategy(None).value),
    );
    let mut classes = BTreeMap::new();
    for task in names
        .tasks
        .iter()
        .filter(|task| task.as_str() != super::HEAD)
    {
        let subject = json!({"task": task});
        record(
            "task_choice",
            subject.clone(),
            json!(a.choice(task).value),
            json!(b.choice(task).value),
        );
        record(
            "task_order",
            subject.clone(),
            json!(a.order(task).value),
            json!(b.order(task).value),
        );
        record(
            "below_bar",
            subject.clone(),
            json!(a.below_bar(task).value),
            json!(b.below_bar(task).value),
        );
        record(
            "speed",
            subject,
            json!(a.speed(task).value),
            json!(b.speed(task).value),
        );
        for (_, class) in super::panel_classes(task) {
            classes
                .entry((task, class))
                .or_insert_with(|| (a.panel_seats(class), b.panel_seats(class)));
        }
    }
    for ((task, class), (before, after)) in classes {
        record(
            "panel_seats",
            json!({"task": task, "class": class}),
            json!(before.map(|s| s.value)),
            json!(after.map(|s| s.value)),
        );
    }
    let plans: BTreeSet<_> = subjects
        .plans
        .keys()
        .chain(saved.config().provider_keys())
        .chain(draft.config().provider_keys())
        .collect();
    for plan in plans {
        let subject = json!({"plan": plan});
        record(
            "keep_free",
            subject.clone(),
            json!(a.keep_free(plan).value),
            json!(b.keep_free(plan).value),
        );
        record(
            "strategy",
            subject.clone(),
            json!(a.strategy(Some(plan)).value),
            json!(b.strategy(Some(plan)).value),
        );
        record(
            "account_order",
            subject.clone(),
            json!(a.account_order(plan).value),
            json!(b.account_order(plan).value),
        );
        record(
            "paid_automatic",
            subject.clone(),
            json!(a.paid_automatic(plan).map(|s| s.value)),
            json!(b.paid_automatic(plan).map(|s| s.value)),
        );
        if let Some((before, after)) = b.declined_since(&a, plan) {
            record("paid_choice", subject, json!(before), json!(after));
        }
    }
    effects
}

fn rules(saved: &Draft, draft: &Draft, subjects: &Subjects, names: &Names) -> Vec<RuleEffect> {
    let mut targets: BTreeSet<Target> = subjects
        .plans
        .keys()
        .map(|plan| Target::Plan(plan.clone()))
        .chain(subjects.models.keys().cloned().map(Target::Model))
        .collect();
    for config in [saved.config(), draft.config()] {
        targets.extend(config.provider_keys().cloned().map(Target::Plan));
        targets.extend(config.model_keys().cloned().map(Target::Model));
    }
    let mut effects = Vec::new();
    for target in &targets {
        let billing = subjects.billing(target.key());
        for task in &names.tasks {
            let read = |draft: &Draft| shown(task, state(draft.config(), target, task, billing));
            let (before, after) = (read(saved), read(draft));
            if before != after {
                effects.push(RuleEffect {
                    kind: "rule",
                    target: target.clone(),
                    task: task.clone(),
                    before,
                    after,
                });
            }
        }
    }
    effects
}

fn other(saved: &Draft, draft: &Draft) -> Vec<OtherEffect> {
    let mut paths = Vec::new();
    for (pointer, _) in difference(&saved.user, &draft.user, &BTreeMap::new()) {
        let mut at = keys(&pointer).expect("the pointer was just built");
        // A removed entry is one edit; list the settings it held.
        let removed = draft.user.pointer(&pointer).is_none();
        settings_in(
            &mut at,
            saved.user.pointer(&pointer).filter(|_| removed),
            &mut paths,
        );
    }
    paths
        .into_iter()
        .filter_map(|at| {
            let pointer = path(&at);
            let read = |draft: &Draft| value_at(draft, &at, &pointer);
            let (before, after) = (read(saved), read(draft));
            // The seat count of a panel class can't be written without the
            // class's other fields, which then repeat the built-in values.
            (at[0] != "panels" || before != after).then_some(OtherEffect {
                path: pointer,
                before,
                after,
            })
        })
        .collect()
}

/// Collect the paths of the settings under `at` that the page doesn't change.
fn settings_in(at: &mut Vec<String>, removed: Option<&Value>, paths: &mut Vec<Vec<String>>) {
    if is_page_field(at) {
        return;
    }
    match removed {
        Some(Value::Object(members)) if !members.is_empty() => {
            for (name, member) in members {
                at.push(name.clone());
                settings_in(at, Some(member), paths);
                at.pop();
            }
        }
        _ => paths.push(at.clone()),
    }
}

/// The value that applies at a path, with built-in values filled in.
fn value_at(draft: &Draft, at: &[String], pointer: &str) -> Value {
    if let [map, class, field] = at {
        if map == "panels" {
            if let Some(value) = super::settings::panel_field(draft, class, field) {
                return value;
            }
        }
    }
    draft
        .effective
        .pointer(pointer)
        .cloned()
        .unwrap_or(Value::Null)
}

/// The tasks whose order lost models of a plan that this draft switches off.
/// Taking the last model of a plan out of the last order that uses it switches
/// that plan off too: both ways of doing it end in the same settings.
fn orders(saved: &Draft, draft: &Draft, subjects: &Subjects, names: &Names) -> Vec<Warning> {
    let (saved, draft) = (View::new(saved, subjects), View::new(draft, subjects));
    let still_on = draft.plans_on(names);
    let mut off = saved.plans_on(names);
    off.retain(|plan| !still_on.contains(plan));
    if off.is_empty() {
        return Vec::new();
    }
    names
        .tasks
        .iter()
        .filter(|task| {
            let left = saved.written_order(task).unwrap_or_default();
            let kept = draft.written_order(task).unwrap_or_default();
            left.iter()
                .any(|entry| off.contains(plan_of(entry)) && !kept.contains(entry))
        })
        .map(|task| Warning::OrderChanged { task: task.clone() })
        .collect()
}

fn splits(saved: &Draft, draft: &Draft) -> Vec<Warning> {
    let config = draft.config();
    let mut splits: Vec<(Target, String)> = Vec::new();
    for target in config
        .provider_keys()
        .cloned()
        .map(Target::Plan)
        .chain(config.model_keys().cloned().map(Target::Model))
    {
        let own = config.rules_at(target.key());
        for list in LISTS {
            let Some(names) = own.and_then(|rules| list.of(rules)) else {
                continue;
            };
            // The names came from the saved list that applied here: the
            // target's own, or the one of the nearest broader entry.
            let mut key = target.key();
            let before = loop {
                let rules = saved.config().rules_at(key);
                if let Some(names) = rules.and_then(|rules| list.of(rules)) {
                    break names.clone();
                }
                match key.rsplit_once('/') {
                    Some((parent, _)) => key = parent,
                    None => break Vec::new(),
                }
            };
            for group in &before {
                let replaced = !names
                    .iter()
                    .any(|name| crate::config_policy::consumer_matches(name, group))
                    && names
                        .iter()
                        .any(|name| below(name, group) && !before.contains(name));
                let split = (target.clone(), group.clone());
                if replaced && !splits.contains(&split) {
                    splits.push(split);
                }
            }
        }
    }
    splits.sort();
    splits
        .into_iter()
        .map(|(target, task)| Warning::RuleSplit { target, task })
        .collect()
}
