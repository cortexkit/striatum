//! Which models and plans a task may use: reading a state from compiled
//! settings, and finding the rule lists that give a wanted state.
//!
//! Every state here comes from [`LiveConfig`]'s own rule, the one selection and
//! the chat picker use. The lists are only proposals until that rule confirms
//! them.

use std::collections::BTreeSet;

use serde::{Deserialize, Deserializer, Serialize};

use super::settings::{Locked, Source, View};
use super::{below, Billing, ChangeProblem, Names, Subjects, HEAD};
use crate::config_overrides::{LiveConfig, RouteCost};
use crate::config_policy::{consumer_matches, EntityPolicy};
use crate::routing_v1::classifier::matches_consumer;

/// The model or plan a rule is for.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Serialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum Target {
    Model(String),
    Plan(String),
}

impl<'de> Deserialize<'de> for Target {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        #[derive(Deserialize)]
        #[serde(untagged)]
        enum Wire {
            Id(String),
            Named(Named),
        }
        #[derive(Deserialize)]
        #[serde(rename_all = "snake_case")]
        enum Named {
            Model(String),
            Plan(String),
        }
        Ok(match Wire::deserialize(deserializer)? {
            Wire::Id(id) | Wire::Named(Named::Model(id)) => Self::Model(id),
            Wire::Named(Named::Plan(id)) => Self::Plan(id),
        })
    }
}

impl Target {
    /// The key of this target's settings entry.
    pub(super) fn key(&self) -> &str {
        let (Self::Model(key) | Self::Plan(key)) = self;
        key
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum CellState {
    /// Routing may pick it by itself.
    Automatic,
    /// It runs only when somebody names it.
    Named,
    Never,
}

/// The state of one model or plan for one task.
#[derive(Debug, Clone, PartialEq, Serialize)]
pub(crate) struct Cell {
    pub state: CellState,
    pub source: Source,
    pub locked: Option<Locked>,
}

/// The rule lists an entry can have.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum List {
    OnlyFor,
    NotFor,
    PinOnlyFor,
    AutomaticFor,
}

pub(super) const LISTS: [List; 4] = [
    List::OnlyFor,
    List::NotFor,
    List::PinOnlyFor,
    List::AutomaticFor,
];

impl List {
    pub(super) fn of(self, rules: &EntityPolicy) -> Option<&Vec<String>> {
        match self {
            Self::OnlyFor => &rules.only_for,
            Self::NotFor => &rules.not_for,
            Self::PinOnlyFor => &rules.pin_only_for,
            Self::AutomaticFor => &rules.automatic_for,
        }
        .as_ref()
    }

    fn slot(self, rules: &mut EntityPolicy) -> &mut Option<Vec<String>> {
        match self {
            Self::OnlyFor => &mut rules.only_for,
            Self::NotFor => &mut rules.not_for,
            Self::PinOnlyFor => &mut rules.pin_only_for,
            Self::AutomaticFor => &mut rules.automatic_for,
        }
    }

    pub(super) fn field(self) -> &'static str {
        match self {
            Self::OnlyFor => "only_for",
            Self::NotFor => "not_for",
            Self::PinOnlyFor => "pin_only_for",
            Self::AutomaticFor => "automatic_for",
        }
    }
}

pub(super) const PIN_ONLY: &str = "pin_only";

pub(super) fn is_rule_field(field: &str) -> bool {
    field == PIN_ONLY || LISTS.iter().any(|list| list.field() == field)
}

fn covers(names: &[String], task: &str) -> bool {
    names.iter().any(|name| consumer_matches(name, task))
}

/// The key one level broader: a model's shorter prefix, then its provider,
/// then nothing.
fn broader(key: &str) -> &str {
    key.rsplit_once('/').map_or("", |(parent, _)| parent)
}

/// Every key whose rules reach `key`, from the provider to `key` itself.
fn levels(key: &str) -> impl Iterator<Item = &str> {
    key.match_indices('/')
        .map(|(end, _)| &key[..end])
        .chain([key])
}

/// What a request of `task` costs, as far as the naming rules care. Selection
/// uses a decision model that is paid by use without asking anybody, so a
/// classification task has no built-in rule against it. One that costs nothing
/// has to be allowed, as for any other task.
fn cost(task: &str, billing: &Billing) -> RouteCost {
    match billing.cost() {
        RouteCost::PayPerUse if matches_consumer(task) => RouteCost::Covered,
        cost => cost,
    }
}

/// The state of `key` for `task` by the rules of `limit` and broader ones.
fn state_within(
    config: &LiveConfig,
    key: &str,
    limit: &str,
    task: &str,
    billing: &Billing,
) -> CellState {
    let allowed = |pinned| {
        config.rules_allow_within(
            task,
            key,
            limit,
            pinned,
            cost(task, billing),
            billing.key_plan_covered,
        )
    };
    if !allowed(true) {
        CellState::Never
    } else if allowed(false) {
        CellState::Automatic
    } else {
        CellState::Named
    }
}

/// The state selection gives `target` for `task`.
pub(super) fn state(
    config: &LiveConfig,
    target: &Target,
    task: &str,
    billing: &Billing,
) -> CellState {
    let Target::Model(route) = target else {
        // No request runs on a plan as such. Its state is that of a model
        // without rules of its own.
        return state_within(config, target.key(), target.key(), task, billing);
    };
    let allowed = |pinned| {
        config.route_allowed_on_plane(
            task,
            route,
            pinned,
            cost(task, billing),
            billing.key_plan_covered,
        )
    };
    if !allowed(true) {
        CellState::Never
    } else if allowed(false) {
        CellState::Automatic
    } else {
        CellState::Named
    }
}

/// A chat's model is always picked by a person, so for the head a model is
/// either listed in the picker or not.
pub(super) fn shown(task: &str, state: CellState) -> CellState {
    match state {
        CellState::Automatic if task == HEAD => CellState::Named,
        state => state,
    }
}

impl View<'_> {
    /// The state of one model or plan for one task, and which setting gives it.
    ///
    /// The source is the most specific level whose rules change the state. A
    /// model's list replaces its plan's, so it has to repeat the plan's names;
    /// a repeated name changes nothing and still counts as the plan's.
    pub(crate) fn cell(&self, target: &Target, task: &str) -> Cell {
        let config = self.draft.config();
        let billing = self.subjects.billing(target.key());
        let key = target.key();
        let state = shown(task, state(config, target, task, billing));
        let at = |limit| shown(task, state_within(config, key, limit, task, billing));
        let mut decided = None;
        let mut before = at("");
        for level in levels(key) {
            let after = at(level);
            if after != before {
                decided = Some(level);
            }
            before = after;
        }
        if before != state {
            // Only the plan's own list of models is left to decide this.
            decided = levels(key).next();
        }
        let own_map = match target {
            Target::Model(_) => "models",
            Target::Plan(_) => "providers",
        };
        let locked = self
            .draft
            .from_fleet(own_map)
            .then_some(Locked::SetForAllComputers);
        let source = match decided {
            _ if locked.is_some() => Source::AllComputers,
            None => Source::BuiltIn,
            Some(level) if level == key => config
                .rules_at(key)
                .into_iter()
                .flat_map(|rules| LISTS.iter().filter_map(|list| list.of(rules)))
                .flatten()
                .filter(|name| consumer_matches(name, task))
                .max_by_key(|name| name.len())
                .filter(|name| *name != task)
                .map_or(Source::Own, |name| Source::Task { id: name.clone() }),
            Some(level)
                if self.draft.from_fleet(if level.contains('/') {
                    "models"
                } else {
                    "providers"
                }) =>
            {
                Source::AllComputers
            }
            // A rule for a model prefix reaches this model like the plan's own
            // rules do, and the page has no row for a prefix.
            Some(_) => Source::Plan {
                id: levels(key).next().unwrap_or(key).to_owned(),
            },
        };
        Cell {
            state,
            source,
            locked,
        }
    }
}

impl Subjects {
    pub(super) fn billing(&self, key: &str) -> &Billing {
        static UNKNOWN: Billing = Billing {
            plane: None,
            key_plan_covered: false,
            free: false,
            plan_class: None,
        };
        self.models
            .get(key)
            .or_else(|| self.plans.get(key))
            .or_else(|| self.plans.get(levels(key).next()?))
            .unwrap_or(&UNKNOWN)
    }
}

/// What a person asked for one cell.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum RuleChoice {
    Automatic,
    Named,
    Never,
    Inherit,
    #[serde(other)]
    Unknown,
}

/// Which of an entry's own lists count when reading what applies at its key.
#[derive(Clone, Copy, PartialEq)]
enum Own {
    All,
    Without(List),
    None,
}

/// How a proposal decides whether a task is on each list.
#[derive(Clone, Copy, PartialEq)]
enum Way {
    /// The whole saved list, wherever it differs from the current one in this
    /// task only. That also brings back a group which had no effect of its own.
    SavedLists,
    /// As in the saved settings. Undoing a change by hand ends where it began.
    Saved,
    /// As in the broader rules.
    Inherited,
    /// By the meaning of each list.
    Rules(CellState),
    /// As in the broader rules, then what the state still needs.
    InheritedRules(CellState),
}

/// Finds rule lists for wanted states. It works on compiled settings; the
/// caller writes the lists that differ into the document and checks again.
pub(super) struct Rules<'a> {
    pub saved: &'a LiveConfig,
    pub names: &'a Names,
    pub subjects: &'a Subjects,
}

impl Rules<'_> {
    /// The names on `list` that apply at `key`.
    fn applied(&self, config: &LiveConfig, key: &str, list: List, own: Own) -> Option<Vec<String>> {
        let mut names = None;
        let mut naming_required = None;
        for (level, at) in levels(key).enumerate() {
            let is_own = at == key;
            let Some(rules) = config.rules_at(at).filter(|_| !is_own || own != Own::None) else {
                continue;
            };
            if let Some(pin_only) = rules.pin_only {
                naming_required = pin_only.then_some(level);
            }
            if let Some(found) = list
                .of(rules)
                .filter(|_| !is_own || own != Own::Without(list))
            {
                names = Some((level, found));
            }
        }
        let (level, names) = names?;
        // A `pin_only: true` more specific than `automatic_for` is not lifted
        // by it. Copying that list next to the `pin_only` would lift it.
        if list == List::AutomaticFor && naming_required.is_some_and(|required| required > level) {
            return None;
        }
        Some(names.clone())
    }

    fn requires_naming(&self, config: &LiveConfig, key: &str, task: &str) -> bool {
        let billing = self.subjects.billing(key);
        levels(key)
            .filter_map(|level| config.rules_at(level)?.pin_only)
            .last()
            .unwrap_or_else(|| {
                config.pin_only_by_default(key, cost(task, billing), billing.key_plan_covered)
            })
    }

    /// The known names that stand for `group` when `task` leaves it: the
    /// broadest ones below it that neither cover `task` nor lie below it.
    fn members(&self, group: &str, task: &str) -> Vec<String> {
        let mut members: Vec<String> = Vec::new();
        for name in self.names.broad_first() {
            if below(name, group)
                && !consumer_matches(name, task)
                && !consumer_matches(task, name)
                && !covers(&members, name)
            {
                members.push(name.to_owned());
            }
        }
        members
    }

    /// Put `task` on a list or take it off. `references` are earlier forms of
    /// the list: when every task of a group they name is back, the group's
    /// name returns, so tasks installed later are covered as before.
    fn place(
        &self,
        names: &mut Vec<String>,
        task: &str,
        listed: bool,
        references: &[Option<Vec<String>>],
    ) {
        if listed {
            if covers(names, task) {
                return;
            }
            for reference in references.iter().flatten() {
                let mut groups: Vec<&String> =
                    reference.iter().filter(|name| below(task, name)).collect();
                groups.sort_by_key(|name| name.len());
                // The group must not reach a known name that is off the list
                // now, the group's own name included when it can be requested.
                let returned = groups.into_iter().find(|group| {
                    self.names
                        .tasks
                        .iter()
                        .filter(|name| consumer_matches(group, name))
                        .all(|name| consumer_matches(task, name) || covers(names, name))
                });
                if let Some(group) = returned {
                    names.retain(|name| !below(name, group));
                    // The list may have named some of the members as well.
                    names.extend(
                        reference
                            .iter()
                            .filter(|name| consumer_matches(group, name))
                            .cloned(),
                    );
                    return;
                }
                if reference.iter().any(|name| name == task) {
                    break;
                }
            }
            // Names below the task say nothing more now. Those of an earlier
            // form stay, so the list can become that form again.
            names.retain(|name| {
                !below(name, task)
                    || references
                        .iter()
                        .flatten()
                        .any(|reference| reference.contains(name))
            });
            names.push(task.into());
            return;
        }
        while let Some(at) = names.iter().position(|name| consumer_matches(name, task)) {
            let group = names.remove(at);
            if group != task {
                for member in self.members(&group, task) {
                    if !covers(names, &member) {
                        names.push(member);
                    }
                }
            }
        }
    }

    /// `config` with the lists at `key` changed for `task`. The result may miss
    /// the wanted state; the caller reads it back.
    fn propose(&self, config: &LiveConfig, key: &str, task: &str, way: Way) -> LiveConfig {
        let saved = LISTS.map(|list| self.applied(self.saved, key, list, Own::All));
        let inherited = LISTS.map(|list| self.applied(config, key, list, Own::None));
        let before = LISTS.map(|list| self.applied(config, key, list, Own::All));
        let mut lists = before.clone();
        let place = |lists: &mut [Option<Vec<String>>; 4], list: List, listed: bool| {
            let at = list as usize;
            // Nothing needs a new `only_for`, and taking a task off a list that
            // isn't there changes nothing.
            if lists[at].is_none() && (list == List::OnlyFor || !listed) {
                return;
            }
            self.place(
                lists[at].get_or_insert_default(),
                task,
                listed,
                &[saved[at].clone(), inherited[at].clone()],
            );
        };
        let copy = |lists: &mut _, from: &[Option<Vec<String>>; 4]| {
            for list in LISTS {
                let listed = listed(list, from[list as usize].as_deref(), task);
                place(lists, list, listed);
            }
        };
        let goal = match way {
            Way::SavedLists => {
                let own = |config: &LiveConfig, list: List| {
                    config
                        .rules_at(key)
                        .is_some_and(|rules| list.of(rules).is_some())
                };
                for list in LISTS {
                    // A list that is broader both then and now isn't this
                    // entry's to bring back.
                    if !own(config, list) && !own(self.saved, list) {
                        continue;
                    }
                    let at = list as usize;
                    let rest = |names: &Option<Vec<String>>| {
                        let mut names = names.clone();
                        if let Some(names) = &mut names {
                            self.place(names, task, false, &[]);
                        }
                        names
                    };
                    if self.same(
                        list,
                        rest(&lists[at]).as_deref(),
                        rest(&saved[at]).as_deref(),
                    ) {
                        lists[at].clone_from(&saved[at]);
                    }
                }
                None
            }
            Way::Saved => {
                copy(&mut lists, &saved);
                None
            }
            Way::Inherited => {
                copy(&mut lists, &inherited);
                None
            }
            Way::InheritedRules(goal) => {
                copy(&mut lists, &inherited);
                Some(goal)
            }
            Way::Rules(goal) => Some(goal),
        };
        match goal {
            None => {}
            Some(CellState::Never) => place(&mut lists, List::NotFor, true),
            Some(CellState::Named) => {
                place(&mut lists, List::NotFor, false);
                place(&mut lists, List::OnlyFor, true);
                // For the head, automatic already means listed.
                if task != HEAD {
                    let automatic = &mut lists[List::AutomaticFor as usize];
                    let broader = automatic.iter().flatten().any(|name| below(task, name));
                    if self.requires_naming(config, key, task) && !broader {
                        if let Some(names) = automatic {
                            names.retain(|name| name != task);
                        }
                    } else {
                        // This list wins over `automatic_for`, so a broader
                        // name there can stay and keep the broader task's
                        // state.
                        place(&mut lists, List::PinOnlyFor, true);
                    }
                }
            }
            Some(CellState::Automatic) => {
                place(&mut lists, List::NotFor, false);
                place(&mut lists, List::PinOnlyFor, false);
                place(&mut lists, List::OnlyFor, true);
                if self.requires_naming(config, key, task) {
                    place(&mut lists, List::AutomaticFor, true);
                }
            }
        }
        let mut rules = config.rules_at(key).cloned().unwrap_or_default();
        for list in LISTS {
            let at = list as usize;
            if !self.same(list, before[at].as_deref(), lists[at].as_deref()) {
                *list.slot(&mut rules) = Some(canonical(
                    &lists[at].take().unwrap_or_default(),
                    saved[at].as_deref(),
                ));
            }
        }
        let next = config.with_rules_at(key, rules);
        let tidied = self.tidy(
            &next,
            key,
            Some(task),
            matches!(way, Way::Inherited | Way::InheritedRules(_)),
        );
        self.keep_decision(config, tidied, key)
    }

    /// An empty `automatic_for` on a plan changes no state, so it looks like
    /// one that can go. But it records that a person decided against automatic
    /// use of a paid key, and a click on another rule must not undo that.
    fn keep_decision(&self, before: &LiveConfig, after: LiveConfig, key: &str) -> LiveConfig {
        let list = |config: &LiveConfig| config.rules_at(key)?.automatic_for.clone();
        if key.contains('/') || list(&after).is_some() || list(before) != Some(Vec::new()) {
            return after;
        }
        let mut rules = after.rules_at(key).cloned().unwrap_or_default();
        rules.automatic_for = Some(Vec::new());
        after.with_rules_at(key, rules)
    }

    /// Whether two values of a list have the same effect on every known name. A
    /// missing `only_for` admits everybody and an empty one nobody; the other
    /// lists do nothing either way.
    fn same(&self, list: List, a: Option<&[String]>, b: Option<&[String]>) -> bool {
        (list != List::OnlyFor || a.is_some() == b.is_some())
            && self.names.all.iter().all(|name| {
                covers(a.unwrap_or_default(), name) == covers(b.unwrap_or_default(), name)
            })
    }

    /// Whether the saved list says the same as `own`. It may also name a group
    /// that `own` only has all members of: splitting that group was one edit,
    /// and with every member back it is undone. The changed `task` itself must
    /// always agree.
    fn as_before(&self, own: &[String], saved: &[String], task: Option<&str>) -> bool {
        self.names.all.iter().all(|name| {
            covers(own, name) == covers(saved, name)
                || (covers(saved, name) && !self.names.tasks.contains(name) && task != Some(name))
        })
    }

    /// Bring the lists at `key` into the one form that their effect has, so it
    /// doesn't show which changes led there. A list with the effect of the
    /// saved one is written as saved. One that only repeats what applies
    /// without it is dropped, with `all` even if it was saved that way.
    fn tidy(&self, config: &LiveConfig, key: &str, task: Option<&str>, all: bool) -> LiveConfig {
        let Some(mut rules) = config.rules_at(key).cloned() else {
            return config.clone();
        };
        for list in LISTS {
            let Some(own) = list.of(&rules).cloned() else {
                continue;
            };
            let without = self.applied(config, key, list, Own::Without(list));
            let repeats = self.same(list, Some(&own), without.as_deref());
            let saved = self.saved.rules_at(key).and_then(|rules| list.of(rules));
            let as_saved = saved.filter(|saved| self.as_before(&own, saved, task));
            if repeats && (all || as_saved.is_none()) {
                *list.slot(&mut rules) = None;
            } else if as_saved.is_some() {
                *list.slot(&mut rules) = as_saved.cloned();
            }
        }
        config.with_rules_at(key, rules)
    }

    /// Give one cell the state a person chose. No other task's state for the
    /// same target may change, except the tasks below the named one. Returns
    /// nothing when the cell has that state already.
    pub(super) fn choose(
        &self,
        config: &LiveConfig,
        target: &Target,
        task: &str,
        choice: RuleChoice,
    ) -> Result<Option<LiveConfig>, ChangeProblem> {
        let key = target.key();
        let billing = self.subjects.billing(key);
        let now = state(config, target, task, billing);
        let goal = match choice {
            RuleChoice::Unknown => return Err(ChangeProblem::UnknownValue),
            RuleChoice::Automatic if task == HEAD => return Err(ChangeProblem::ChosenInChat),
            RuleChoice::Automatic => CellState::Automatic,
            RuleChoice::Named => CellState::Named,
            RuleChoice::Never => CellState::Never,
            RuleChoice::Inherit => {
                if matches!(target, Target::Plan(_)) {
                    return Err(ChangeProblem::NothingToInherit);
                }
                state_within(config, key, broader(key), task, billing)
            }
        };
        let inherit = choice == RuleChoice::Inherit;
        // An inherited state is one of the rules alone: the plan's list of
        // models applies to the model with or without its own rules.
        let reached = |config: &LiveConfig| {
            let state = if inherit {
                state_within(config, key, key, task, billing)
            } else {
                state(config, target, task, billing)
            };
            shown(task, state) == shown(task, goal)
        };
        if !inherit && shown(task, now) == shown(task, goal) {
            return Ok(None);
        }
        let ways: &[Way] = if inherit {
            &[Way::Inherited, Way::InheritedRules(goal)]
        } else {
            &[Way::SavedLists, Way::Saved, Way::Rules(goal)]
        };
        let mut problem = ChangeProblem::CannotApply;
        for way in ways {
            let next = self.propose(config, key, task, *way);
            if !reached(&next) {
                problem = if state(&next, target, task, billing)
                    != state_within(&next, key, key, task, billing)
                {
                    ChangeProblem::NotInPlan
                } else {
                    ChangeProblem::CannotApply
                };
                continue;
            }
            let kept = self.names.tasks.iter().all(|other| {
                consumer_matches(task, other)
                    || state(config, target, other, billing) == state(&next, target, other, billing)
            });
            if kept {
                return Ok(Some(next));
            }
            problem = ChangeProblem::BroaderTask;
        }
        if inherit && reached(config) {
            return Ok(None);
        }
        Err(problem)
    }

    /// The model entries below `key` that have rules of their own in `config`
    /// or in the saved settings, broadest first.
    pub(super) fn entries_below(&self, config: &LiveConfig, key: &str) -> Vec<String> {
        let found: BTreeSet<String> = [config, self.saved]
            .into_iter()
            .flat_map(|config| self.entries_in(config, key))
            .collect();
        let mut found: Vec<String> = found.into_iter().collect();
        found.sort_by_key(String::len);
        found
    }

    fn entries_in(&self, config: &LiveConfig, key: &str) -> Vec<String> {
        config
            .model_keys()
            .filter(|model| {
                model
                    .strip_prefix(key)
                    .is_some_and(|rest| rest.starts_with('/'))
            })
            .filter(|model| {
                config.rules_at(model).is_some_and(|rules| {
                    rules.pin_only.is_some() || LISTS.iter().any(|list| list.of(rules).is_some())
                })
            })
            .cloned()
            .collect()
    }

    /// Write a model's lists as saved wherever that gives every task the state
    /// it has now, once what the model takes over is as saved again. A list may
    /// have been dropped or split while the plan was edited, and the plan's undo
    /// has to undo that too. `before` holds the settings before this change.
    fn restore(&self, before: &LiveConfig, config: LiveConfig, key: &str) -> LiveConfig {
        let pin_only = |config: &LiveConfig| {
            levels(broader(key))
                .filter_map(|level| config.rules_at(level)?.pin_only)
                .last()
        };
        if pin_only(&config) != pin_only(self.saved) {
            return config;
        }
        let taken_over = |config| LISTS.map(|list| self.applied(config, key, list, Own::None));
        let (now, saved) = (taken_over(&config), taken_over(self.saved));
        if LISTS.iter().any(|list| {
            let at = *list as usize;
            !self.same(*list, now[at].as_deref(), saved[at].as_deref())
        }) {
            return config;
        }
        let billing = self.subjects.billing(key);
        let saved = self.saved.rules_at(key).cloned().unwrap_or_default();
        let mut config = config;
        let each: [&[List]; 5] = [
            &LISTS,
            &[List::OnlyFor],
            &[List::NotFor],
            &[List::PinOnlyFor],
            &[List::AutomaticFor],
        ];
        for lists in each {
            let mut rules = config.rules_at(key).cloned().unwrap_or_default();
            let mut changed = false;
            for list in lists {
                let from = list.of(&saved).cloned();
                // A list the saved file doesn't have goes only if it kept a
                // state while the plan was edited. One without an effect then
                // was written on purpose, in the Advanced tab.
                if from.is_none() && !self.matters(before, key, *list) {
                    continue;
                }
                changed |= list.of(&rules) != from.as_ref();
                *list.slot(&mut rules) = from;
            }
            if !changed {
                continue;
            }
            let restored = config.with_rules_at(key, rules);
            let read =
                |config: &LiveConfig, task: &str| state_within(config, key, key, task, billing);
            if self
                .names
                .tasks
                .iter()
                .all(|task| read(&restored, task) == read(&config, task))
            {
                config = restored;
            }
        }
        config
    }

    /// Whether the own list at `key` decides any task's state.
    fn matters(&self, config: &LiveConfig, key: &str, list: List) -> bool {
        let Some(mut rules) = config.rules_at(key).cloned() else {
            return false;
        };
        if list.slot(&mut rules).take().is_none() {
            return false;
        }
        let billing = self.subjects.billing(key);
        let without = config.with_rules_at(key, rules);
        self.names.tasks.iter().any(|task| {
            state_within(config, key, key, task, billing)
                != state_within(&without, key, key, task, billing)
        })
    }

    /// Whether an own list at `key` says something else about `task` than what
    /// would apply without that list.
    ///
    /// The page only ever widens an `only_for` that it copied from the plan. One
    /// that leaves out a task the plan admits was written to keep the model for
    /// its own tasks, so everything it leaves out is meant for this model.
    fn differs(&self, config: &LiveConfig, key: &str, list: List, task: &str) -> bool {
        let Some(own) = config.rules_at(key).and_then(|rules| list.of(rules)) else {
            return false;
        };
        let without = self.applied(config, key, list, Own::Without(list));
        let admits = |task: &str| listed(list, without.as_deref(), task);
        covers(own, task) != admits(task)
            || (list == List::OnlyFor
                && !covers(own, task)
                && self
                    .names
                    .tasks
                    .iter()
                    .any(|other| admits(other) && !covers(own, other)))
    }

    /// Whether the model's own entry for `task` on this list is a choice made
    /// for the model, not a name the list had to repeat from the broader one.
    ///
    /// A choice in the saved settings still counts while an edited plan happens
    /// to agree with it. Otherwise undoing the plan's edit would take the
    /// model's own rule with it.
    fn chosen(&self, config: &LiveConfig, key: &str, list: List, task: &str) -> bool {
        self.differs(config, key, list, task)
            || (self.differs(self.saved, key, list, task) && self.as_saved(config, key, list, task))
    }

    /// Whether the own list at `key` treats `task` as the saved one does.
    fn as_saved(&self, config: &LiveConfig, key: &str, list: List, task: &str) -> bool {
        let own = |config: &LiveConfig| {
            let names = config.rules_at(key).and_then(|rules| list.of(rules));
            names.map(|names| covers(names, task))
        };
        own(self.saved) == own(config)
    }

    /// Carry a change at `key` to the models below it that have their own
    /// rules. `before` holds the settings before the change, `after` the ones
    /// with it.
    ///
    /// A list on a model replaces the plan's list as a whole. Without this
    /// step, "never use this plan" would leave out every model with a list for
    /// another task, and a plan's new list would reach a model's own choice.
    /// So a name the model's list only repeats follows the plan's list, and a
    /// state a person chose for the model stays.
    pub(super) fn carry(
        &self,
        before: &LiveConfig,
        after: LiveConfig,
        key: &str,
    ) -> Result<LiveConfig, ChangeProblem> {
        let mut config = after;
        for model in self.entries_below(&config, key) {
            let billing = self.subjects.billing(&model);
            let read = |config: &LiveConfig, limit: &str, task: &str| {
                state_within(config, &model, limit, task, billing)
            };
            let own_naming = |config: &LiveConfig| config.rules_at(&model)?.pin_only;
            // With both the plan and the model as saved, the saved state is the
            // right one, even if the plan's edit had changed it in between.
            let restored = |config: &LiveConfig, task: &str| {
                own_naming(config) == own_naming(self.saved)
                    && LISTS.iter().all(|list| {
                        let names = |config| self.applied(config, &model, *list, Own::All);
                        listed(*list, names(config).as_deref(), task)
                            == listed(*list, names(self.saved).as_deref(), task)
                    })
                    && [broader(&model), &model]
                        .iter()
                        .all(|limit| read(config, limit, task) == read(self.saved, limit, task))
            };
            let mut expected = Vec::new();
            for task in self.names.broad_first() {
                let state = read(before, &model, task);
                let chosen = LISTS.map(|list| self.chosen(before, &model, list, task));
                let differs = state != read(before, broader(&model), task);
                let follows = chosen == [false; 4] && !differs && own_naming(before).is_none();
                if let Some(next) = self.follow(&config, &model, task, chosen, false) {
                    config = next;
                }
                if follows && read(&config, &model, task) != read(&config, broader(&model), task) {
                    if let Some(next) = self.follow(&config, &model, task, chosen, true) {
                        config = next;
                    }
                }
                if restored(&config, task) {
                    expected.push((task, read(&config, &model, task)));
                } else if differs {
                    if read(&config, &model, task) != state {
                        // Without a way the check below refuses the change.
                        if let Some(next) = [Way::SavedLists, Way::Saved, Way::Rules(state)]
                            .into_iter()
                            .map(|way| self.propose(&config, &model, task, way))
                            .find(|next| read(next, &model, task) == state)
                        {
                            config = next;
                        }
                    }
                    expected.push((task, state));
                } else if follows {
                    expected.push((task, read(&config, broader(&model), task)));
                }
                // Otherwise the plan only happened to agree with the model's
                // own rule. That rule stays, whatever the plan says now. A
                // model kept for one task must not open up to another because
                // the plan does.
            }
            config = self.restore(before, self.tidy(&config, &model, None, false), &model);
            if expected.iter().any(|(task, state)| {
                self.names.tasks.contains(*task) && read(&config, &model, task) != *state
            }) {
                return Err(ChangeProblem::ModelRules);
            }
        }
        Ok(config)
    }

    /// Take over the broader lists for `task` in the model's own lists, except
    /// where the model's own entry was `chosen`. A name that also covers a
    /// broader task somebody can request stays, unless `split`: most such names
    /// have no effect here, and splitting one costs the broader task its place.
    /// Returns nothing when no list changes.
    fn follow(
        &self,
        config: &LiveConfig,
        key: &str,
        task: &str,
        chosen: [bool; 4],
        split: bool,
    ) -> Option<LiveConfig> {
        let mut rules = config.rules_at(key).cloned().unwrap_or_default();
        let mut followed = false;
        for list in LISTS {
            let without = self.applied(config, key, list, Own::Without(list));
            let wanted = listed(list, without.as_deref(), task);
            let saved = self.applied(self.saved, key, list, Own::All);
            let Some(names) = list.slot(&mut rules) else {
                continue;
            };
            if chosen[list as usize] || covers(names, task) == wanted {
                continue;
            }
            let mut placed = names.clone();
            self.place(&mut placed, task, wanted, &[saved.clone(), without]);
            let costs_others = self.names.tasks.iter().any(|other| {
                !consumer_matches(task, other) && covers(names, other) != covers(&placed, other)
            });
            if costs_others && !split {
                continue;
            }
            *names = canonical(&placed, saved.as_deref());
            followed = true;
        }
        followed.then(|| config.with_rules_at(key, rules))
    }
}

/// Whether a list that applies names `task`. No `only_for` admits everybody.
fn listed(list: List, names: Option<&[String]>, task: &str) -> bool {
    names.map_or(list == List::OnlyFor, |names| covers(names, task))
}

/// The one form of a list with the effect of `names`: the saved names it still
/// covers, in their order, then the broadest of the others by name.
fn canonical(names: &[String], saved: Option<&[String]>) -> Vec<String> {
    let mut form: Vec<String> = saved
        .unwrap_or_default()
        .iter()
        .filter(|name| covers(names, name))
        .cloned()
        .collect();
    let added: BTreeSet<&String> = names
        .iter()
        .filter(|name| !covers(&form, name))
        .filter(|name| !names.iter().any(|other| below(name, other)))
        .collect();
    form.extend(added.into_iter().cloned());
    form
}
