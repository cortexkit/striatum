//! Reads every setting the page shows, with the place its value comes from.

use std::collections::BTreeMap;

use cortexkit_role_routing::service_tier::ServiceTier;
use serde::{Deserialize, Serialize};
use striatum_core::accounts::AccountStrategy;
use striatum_core::panel::{ClassPanelPolicy, PanelClass};

use super::draft::Draft;
use super::rules::Target;
use super::{Subjects, HEAD};
use crate::config_overrides::PaidKeys;
use crate::config_policy::{
    consumer_matches, BelowBarPolicy, ConsumerLadderSource, ConsumerMode, ConsumerPolicy,
};
use crate::select_policy::Consumer;
use crate::tier_settings::Tier;

/// Where a value comes from.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(tag = "from", rename_all = "snake_case")]
pub(crate) enum Source {
    /// Set for exactly this row.
    Own,
    /// Set for a broader task.
    Task {
        id: String,
    },
    /// Set for the plan.
    Plan {
        id: String,
    },
    /// The general setting.
    All,
    /// Set for all computers.
    AllComputers,
    BuiltIn,
}

/// Why a setting can't be changed here.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum Locked {
    ChosenInChat,
    NoChoice,
    SetForAllComputers,
    /// Only the caller knows the catalog, so nothing here returns it.
    CatalogUnavailable,
}

/// One setting as the page draws it.
#[derive(Debug, Clone, PartialEq, Serialize)]
pub(crate) struct Setting<T> {
    pub value: T,
    pub source: Source,
    /// The values that work here now. Numbers have `min` and `max` instead.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub options: Option<Vec<T>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub min: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub max: Option<f64>,
    pub locked: Option<Locked>,
}

impl<T> Setting<T> {
    fn new(value: T, source: Source) -> Self {
        Self {
            value,
            source,
            options: None,
            min: None,
            max: None,
            locked: None,
        }
    }

    fn options(mut self, options: impl Into<Vec<T>>) -> Self {
        self.options = Some(options.into());
        self
    }

    fn range(mut self, min: f64, max: f64) -> Self {
        self.min = Some(min);
        self.max = Some(max);
        self
    }

    fn locked(mut self, locked: Option<Locked>) -> Self {
        self.locked = locked;
        self
    }
}

/// How a task gets its model.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum Choice {
    Automatic,
    Order,
    Panel,
    Chat,
}

/// One plan or model that a task uses at another speed than the task's own.
#[derive(Debug, Clone, PartialEq, Serialize)]
pub(crate) struct SpeedException {
    pub target: Target,
    pub value: ServiceTier,
}

/// The panel classes with their settings keys.
const CLASSES: [(PanelClass, &str); 7] = [
    (PanelClass::Audit, "audit"),
    (PanelClass::DesignReview, "design_review"),
    (PanelClass::Diagnose, "diagnose"),
    (PanelClass::Evaluate, "evaluate"),
    (PanelClass::Explain, "explain"),
    (PanelClass::Spec, "spec"),
    (PanelClass::Lab, "lab"),
];

/// The most models one panel may seat.
pub(super) const MOST_SEATS: usize = 8;

/// The panel classes `task` asks for, or nothing for a task without panels.
/// Selection judges lab panels by the lab consumer's rules and every other
/// class by Athena's, so exactly those two names have panels.
pub(crate) fn panel_classes(task: &str) -> Vec<(PanelClass, &'static str)> {
    let lab = task == Consumer::Lab.id();
    if !lab && task != Consumer::Athena.id() {
        return Vec::new();
    }
    CLASSES
        .into_iter()
        .filter(|(class, _)| (*class == PanelClass::Lab) == lab)
        .collect()
}

pub(super) fn class_policy(draft: &Draft, class: PanelClass) -> ClassPanelPolicy {
    crate::panel_policy::class_policy(draft.config().panels(), class)
}

/// One field of a panel class, from its entry or the built-in policy.
pub(super) fn panel_field(draft: &Draft, class: &str, field: &str) -> Option<serde_json::Value> {
    let (class, _) = CLASSES.into_iter().find(|(_, key)| *key == class)?;
    let policy = class_policy(draft, class);
    Some(match field {
        "top_k" => serde_json::json!(policy.top_k),
        "by" => serde_json::json!(policy.by),
        "extra" => serde_json::json!(policy.extra),
        "extra_by" => serde_json::json!(policy.extra_by),
        "floor" => serde_json::json!(policy.floor),
        _ => return None,
    })
}

/// Reads one draft. The change code confirms its edits through the same
/// functions, so the page can't show something else than was checked.
#[derive(Clone, Copy)]
pub(crate) struct View<'a> {
    pub(super) draft: &'a Draft,
    pub(super) subjects: &'a Subjects,
}

impl<'a> View<'a> {
    pub(crate) fn new(draft: &'a Draft, subjects: &'a Subjects) -> Self {
        Self { draft, subjects }
    }

    fn is_own(&self, keys: &[&str]) -> bool {
        self.draft.user.pointer(&super::draft::path(keys)).is_some()
    }

    pub(super) fn fleet_lock(&self, map: &str) -> Option<Locked> {
        self.draft
            .from_fleet(map)
            .then_some(Locked::SetForAllComputers)
    }

    /// The quality score for difficulty 100; null follows the strongest model.
    pub(crate) fn quality_scale(&self) -> Setting<Option<f64>> {
        const FIELD: &str = "quality_at_100";
        let value = self
            .draft
            .effective
            .get(FIELD)
            .and_then(serde_json::Value::as_f64);
        let source = if self.is_own(&[FIELD]) {
            Source::Own
        } else if self.draft.from_fleet(FIELD) {
            Source::AllComputers
        } else {
            Source::BuiltIn
        };
        Setting::new(value, source)
    }

    /// Whether paid keys wait until no plan can do a job.
    pub(crate) fn paid_keys(&self) -> Setting<PaidKeys> {
        const FIELD: &str = "paid_keys";
        let source = if self.is_own(&[FIELD]) {
            Source::Own
        } else if self.draft.from_fleet(FIELD) {
            Source::AllComputers
        } else {
            Source::BuiltIn
        };
        Setting::new(self.draft.config().paid_keys(), source)
            .options([PaidKeys::AfterPlans, PaidKeys::ByPrice])
    }

    pub(super) fn policy(&self, task: &str) -> ConsumerPolicy {
        let ladder = self.subjects.tasks.get(task).cloned().flatten();
        self.draft.config().consumer_policy(
            task,
            &ConsumerPolicy {
                mode: ladder.as_ref().map(|_| ConsumerMode::Ladder),
                ladder,
                ladder_source: Some(ConsumerLadderSource::Declaration),
                ..Default::default()
            },
            &BTreeMap::new(),
        )
    }

    /// The most specific consumers entry that sets `field` for `task`.
    fn task_source(&self, task: &str, field: &str) -> Source {
        if self.draft.from_fleet("consumers") {
            return Source::AllComputers;
        }
        let name = self
            .draft
            .config()
            .consumer_entries()
            .map(|(name, _)| name)
            .filter(|name| consumer_matches(name, task))
            .filter(|name| self.is_own(&["consumers", name, field]))
            .max_by_key(|name| name.len());
        match name {
            None => Source::BuiltIn,
            Some(name) if name == task => Source::Own,
            Some(name) => Source::Task { id: name.clone() },
        }
    }

    pub(crate) fn choice(&self, task: &str) -> Setting<Choice> {
        let only = |choice, locked| {
            Setting::new(choice, Source::BuiltIn)
                .options([choice])
                .locked(Some(locked))
        };
        if task == HEAD {
            return only(Choice::Chat, Locked::ChosenInChat);
        }
        if !panel_classes(task).is_empty() {
            return only(Choice::Panel, Locked::NoChoice);
        }
        let policy = self.policy(task);
        if policy.pin.is_some() {
            // A fixed model overrides both the mode and the ladder.
            return Setting::new(Choice::Order, self.task_source(task, "pin"))
                .options([Choice::Order])
                .locked(Some(
                    self.fleet_lock("consumers").unwrap_or(Locked::NoChoice),
                ));
        }
        let value = match policy.mode {
            Some(ConsumerMode::Ladder) => Choice::Order,
            _ => Choice::Automatic,
        };
        let has_order = policy.ladder.is_some_and(|ladder| !ladder.is_empty());
        let options = if has_order {
            vec![Choice::Automatic, Choice::Order]
        } else {
            vec![Choice::Automatic]
        };
        Setting::new(value, self.task_source(task, "mode"))
            .options(options)
            .locked(self.fleet_lock("consumers"))
    }

    /// The task's order as written in the settings or declared by its module,
    /// also while the task chooses automatically.
    pub(crate) fn order(&self, task: &str) -> Setting<Vec<String>> {
        let policy = self.policy(task);
        let field = if policy.pin.is_some() {
            "pin"
        } else {
            "ladder"
        };
        let locked = if task == HEAD {
            Some(Locked::ChosenInChat)
        } else if !panel_classes(task).is_empty() || policy.pin.is_some() {
            Some(Locked::NoChoice)
        } else {
            self.fleet_lock("consumers")
        };
        Setting::new(
            policy.ladder.unwrap_or_default(),
            self.task_source(task, field),
        )
        .locked(locked)
    }

    pub(crate) fn below_bar(&self, task: &str) -> Setting<BelowBarPolicy> {
        Setting::new(
            self.policy(task).below_bar.unwrap_or_default(),
            self.task_source(task, "below_bar"),
        )
        .options([BelowBarPolicy::Refuse, BelowBarPolicy::BestEffort])
        .locked(self.fleet_lock("consumers"))
    }

    pub(crate) fn speed(&self, task: &str) -> Setting<Tier> {
        Setting::new(
            self.policy(task).service_tier.unwrap_or(Tier::Standard),
            self.task_source(task, "service_tier"),
        )
        .options([Tier::Standard, Tier::Fast, Tier::Ultrafast])
        .locked(self.fleet_lock("consumers"))
    }

    /// The plans, and models of them, that `task` uses at another speed than
    /// [`Self::speed`] says: a speed set for a plan or a model applies where the
    /// task has none, and a task can set one for a single plan or model. A model
    /// is named only when it differs from its plan.
    pub(crate) fn speed_exceptions(&self, task: &str) -> Vec<SpeedException> {
        let config = self.draft.config();
        let resolver = config.tier_resolver(task, None);
        let speed = |provider: &str, model: &str| {
            resolver
                .resolve(provider, model)
                .unwrap_or(ServiceTier::Standard)
        };
        let of_task = self.speed(task).value.value();
        config
            .keys_with_service_tier(task)
            .into_iter()
            .filter_map(|key| {
                let (provider, model) = key.split_once('/').unwrap_or((&key, ""));
                if !self.subjects.plans.contains_key(provider) {
                    return None;
                }
                let value = speed(provider, model);
                let (target, otherwise) = if model.is_empty() {
                    (Target::Plan(key), of_task)
                } else {
                    let of_plan = speed(provider, "");
                    (Target::Model(key), of_plan)
                };
                (value != otherwise).then_some(SpeedException { target, value })
            })
            .collect()
    }

    pub(crate) fn keep_free(&self, plan: &str) -> Setting<f64> {
        let source = if self.draft.from_fleet("providers") {
            Source::AllComputers
        } else if self.is_own(&["providers", plan, "keep_free_percent"]) {
            Source::Own
        } else {
            Source::BuiltIn
        };
        Setting::new(
            self.draft.config().pricing().keep_free_percent(plan),
            source,
        )
        .range(0.0, 100.0)
        .locked(self.fleet_lock("providers"))
    }

    /// The source of an account setting of one plan, or of the general one.
    fn account_source(&self, plan: Option<&str>, field: &str) -> Source {
        let general_own = self.is_own(&["accounts", field]);
        let general_fleet = || {
            self.draft.from_fleet("accounts")
                && self.draft.saved.fleet.as_ref().is_some_and(|fleet| {
                    fleet
                        .get("accounts")
                        .is_some_and(|accounts| accounts.get(field).is_some())
                })
        };
        let Some(plan) = plan else {
            return if general_own {
                Source::Own
            } else if self.draft.from_fleet("accounts") {
                Source::AllComputers
            } else {
                Source::BuiltIn
            };
        };
        if self.draft.from_fleet("providers") {
            Source::AllComputers
        } else if self.is_own(&["providers", plan, "accounts", field]) {
            Source::Own
        } else if general_own {
            Source::All
        } else if general_fleet() {
            Source::AllComputers
        } else {
            Source::BuiltIn
        }
    }

    fn account_lock(&self, plan: Option<&str>) -> Option<Locked> {
        self.fleet_lock(if plan.is_some() {
            "providers"
        } else {
            "accounts"
        })
    }

    /// Which account takes a request, for one plan or, without one, for every
    /// plan that sets nothing itself.
    pub(crate) fn strategy(&self, plan: Option<&str>) -> Setting<AccountStrategy> {
        // No provider has an empty id, so it reads the general settings.
        let policy = self
            .draft
            .config()
            .allocator_policy_ref(plan.unwrap_or_default());
        Setting::new(policy.strategy, self.account_source(plan, "strategy"))
            .options([
                AccountStrategy::Sticky,
                AccountStrategy::Hybrid,
                AccountStrategy::RoundRobin,
                AccountStrategy::Ordered,
            ])
            .locked(self.account_lock(plan))
    }

    pub(crate) fn account_order(&self, plan: &str) -> Setting<Vec<String>> {
        let policy = self.draft.config().allocator_policy_ref(plan);
        Setting::new(
            policy.account_order.clone(),
            self.account_source(Some(plan), "order"),
        )
        .locked(self.account_lock(Some(plan)))
    }

    /// Whether routing may pick a pay-per-use plan by itself, or `None` for a
    /// plan that isn't pay-per-use.
    pub(crate) fn paid_automatic(&self, plan: &str) -> Option<Setting<bool>> {
        let config = self.draft.config();
        if !self.plan_is_paid(plan) {
            return None;
        }
        let named_only = config
            .rules_at(plan)
            .and_then(|rules| rules.pin_only)
            .unwrap_or(true);
        let source = if self.draft.from_fleet("providers") {
            Source::AllComputers
        } else if self.is_own(&["providers", plan, super::rules::PIN_ONLY]) {
            Source::Own
        } else {
            Source::BuiltIn
        };
        Some(
            Setting::new(!named_only, source)
                .options([true, false])
                .locked(self.fleet_lock("providers")),
        )
    }

    fn plan_is_paid(&self, plan: &str) -> bool {
        let billing = self.subjects.billing(plan);
        billing.plan_class.map_or_else(
            // Only a view without the live catalog needs the settings-only rule.
            || {
                self.draft.config().pin_only_by_default(
                    plan,
                    billing.cost(),
                    billing.key_plan_covered,
                )
            },
            |class| class == striatum_core::billing::RouteBilling::PayPerToken,
        )
    }

    /// How many models one panel class wants, or `None` for an unknown class.
    pub(crate) fn panel_seats(&self, class: &str) -> Option<Setting<usize>> {
        let (class, key) = CLASSES.into_iter().find(|(_, key)| *key == class)?;
        let policy = class_policy(self.draft, class);
        let source = if self.draft.from_fleet("panels") {
            Source::AllComputers
        } else if self.is_own(&["panels", key]) {
            Source::Own
        } else {
            Source::BuiltIn
        };
        Some(
            Setting::new(policy.width(), source)
                .range((policy.extra + 1) as f64, MOST_SEATS as f64)
                .locked(self.fleet_lock("panels")),
        )
    }
}
