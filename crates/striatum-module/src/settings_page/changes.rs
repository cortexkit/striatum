//! The changes the app can send, and the edits each one becomes.
//!
//! Every change ends in [`Draft::with_user`], which validates the edited
//! settings, and is read back through [`View`] or the rule function before it
//! is returned. A change whose result can't be confirmed is refused.

use serde::de::DeserializeOwned;
use serde::{Deserialize, Deserializer, Serialize};
use serde_json::{json, Map, Number, Value};
use striatum_core::panel::ClassPanelPolicy;

use super::draft::Draft;
use super::quick_setup::QuickSetup;
use super::rules::{is_rule_field, state, RuleChoice, Rules, Target, LISTS, PIN_ONLY};
use super::settings::{class_policy, panel_classes, Choice, Locked, View, MOST_SEATS};
use super::{ChangeProblem, Names, Refusal, Subjects};
use crate::config_overrides::LiveConfig;

/// One click on the page. Names and values the settings don't know are kept as
/// sent, so each is refused with its own reason.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub(crate) enum Change {
    QualityScale {
        /// Null follows the strongest model.
        #[serde(deserialize_with = "required")]
        top_score: Option<Number>,
    },
    PaidKeys {
        value: String,
    },
    Rule {
        target: Target,
        task: String,
        state: RuleChoice,
    },
    TaskChoice {
        task: String,
        choice: String,
    },
    TaskOrder {
        task: String,
        order: Vec<String>,
    },
    BelowBar {
        task: String,
        action: String,
    },
    Speed {
        task: String,
        speed: String,
    },
    KeepFree {
        plan: String,
        percent: Number,
    },
    Strategy {
        /// Null for the setting every plan without its own uses.
        #[serde(deserialize_with = "required")]
        plan: Option<String>,
        strategy: String,
    },
    AccountOrder {
        plan: String,
        account_ids: Vec<String>,
    },
    PaidAutomatic {
        plan: String,
        on: bool,
    },
    /// The answer to the page's question about a paid key. Unlike the switch
    /// above, it is saved also when it changes nothing for any task.
    PaidChoice {
        plan: String,
        on: bool,
    },
    PanelSeats {
        task: String,
        class: String,
        /// Every seat of the panel, with its additional models.
        wanted: u64,
    },
    /// The answers of the first-use assistant.
    QuickSetup(QuickSetup),
    /// Exactly one of the fields is set.
    Reset {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        task: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        model: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        plan: Option<String>,
    },
}

/// Null has a meaning of its own here, so a missing field must not read as null.
fn required<'de, D: Deserializer<'de>, T: Deserialize<'de>>(
    deserializer: D,
) -> Result<Option<T>, D::Error> {
    Option::deserialize(deserializer)
}

impl Change {
    /// Read the `change` of a request.
    pub(crate) fn parse(change: Value) -> Result<Self, Refusal> {
        serde_json::from_value(change).map_err(|error| Refusal::InvalidChange {
            reason: ChangeProblem::Malformed,
            reasons: vec![error.to_string()],
        })
    }
}

/// A value of a closed list by its settings spelling.
pub(super) fn known_value<T: DeserializeOwned>(text: &str) -> Result<T, ChangeProblem> {
    serde_json::from_value(json!(text)).map_err(|_| ChangeProblem::UnknownValue)
}

impl Draft {
    /// This draft with one more change, or a refusal that leaves it as it is.
    ///
    /// A quick setup's `level` depends on scores this module doesn't have and is
    /// refused here. Its caller uses [`Draft::switch_plans`] and
    /// [`Draft::set_level_and_reserve`] instead.
    pub(crate) fn change(&self, subjects: &Subjects, change: &Change) -> Result<Draft, Refusal> {
        if let Change::QuickSetup(answers) = change {
            return self
                .switch_plans(subjects, answers)?
                .set_level_and_reserve(subjects, answers, None);
        }
        self.edit(subjects, |editor| editor.apply(change))
    }

    /// Run `edit` on this draft, and blame what it can't write on the change.
    pub(super) fn edit<T>(
        &self,
        subjects: &Subjects,
        edit: impl FnOnce(&Editor<'_>) -> Result<T, Refusal>,
    ) -> Result<T, Refusal> {
        let saved = Draft::unedited(&self.saved);
        let names = Names::known(subjects, &[&saved, self]);
        let editor = Editor {
            draft: self,
            saved: &saved,
            subjects,
            names: &names,
        };
        edit(&editor).map_err(|refusal| match refusal {
            // The edits came from this change, so the change is what's wrong.
            Refusal::InvalidEdits { reasons, .. } => Refusal::InvalidChange {
                reason: ChangeProblem::SettingsRefused,
                reasons,
            },
            refusal => refusal,
        })
    }
}

/// One settings field and its new value; `None` removes it.
type Field<'a> = (&'a [&'a str], Option<Value>);

pub(super) struct Editor<'a> {
    pub(super) draft: &'a Draft,
    pub(super) saved: &'a Draft,
    pub(super) subjects: &'a Subjects,
    pub(super) names: &'a Names,
}

impl Editor<'_> {
    pub(super) fn view(&self) -> View<'_> {
        View::new(self.draft, self.subjects)
    }

    pub(super) fn rules(&self) -> Rules<'_> {
        Rules {
            saved: self.saved.config(),
            names: self.names,
            subjects: self.subjects,
        }
    }

    fn known_task(&self, task: &str) -> Result<(), ChangeProblem> {
        self.names
            .all
            .contains(task)
            .then_some(())
            .ok_or(ChangeProblem::UnknownTask)
    }

    fn known_model(&self, model: &str) -> Result<(), ChangeProblem> {
        let named = |draft: &Draft| {
            let config = draft.config();
            config.model_keys().any(|key| key == model)
                || config.consumer_entries().any(|(_, policy)| {
                    policy.ladder.iter().flatten().any(|entry| {
                        cortexkit_role_routing::select::RouteRef::parse_pin(entry)
                            .is_some_and(|route| route.route_key() == model)
                    })
                })
        };
        (self.subjects.models.contains_key(model) || named(self.draft) || named(self.saved))
            .then_some(())
            .ok_or(ChangeProblem::UnknownModel)
    }

    fn known_plan(&self, plan: &str) -> Result<(), ChangeProblem> {
        let named = |draft: &Draft| draft.config().provider_keys().any(|key| key == plan);
        (self.subjects.plans.contains_key(plan) || named(self.draft) || named(self.saved))
            .then_some(())
            .ok_or(ChangeProblem::UnknownPlan)
    }

    /// The daemon takes a whole map from this computer or from the value set
    /// for all computers. One own field would switch off every other value set
    /// for all computers in that map, so such a map can't be changed here.
    pub(super) fn editable(&self, map: &str) -> Result<(), ChangeProblem> {
        if self.draft.from_fleet(map) {
            return Err(ChangeProblem::SetForAllComputers);
        }
        Ok(())
    }

    pub(super) fn apply(&self, change: &Change) -> Result<Draft, Refusal> {
        match change {
            Change::QualityScale { top_score } => {
                if top_score
                    .as_ref()
                    .is_some_and(|score| !score.as_f64().is_some_and(|score| score > 0.0))
                {
                    return Err(ChangeProblem::UnknownValue.into());
                }
                let field: &[&str] = &["quality_at_100"];
                let Some(score) = top_score else {
                    // Without an own value the one for all computers applies.
                    let mut user = self.draft.user.clone();
                    self.put(&mut user, field, None, false);
                    return Draft::with_user(&self.draft.saved, self.draft.edits(), user);
                };
                let wanted = score.as_f64();
                self.set(&[(field, Some(json!(score)))], true, |view| {
                    view.quality_scale().value == wanted
                })
            }
            Change::PaidKeys { value } => {
                let wanted: crate::config_overrides::PaidKeys = known_value(value)?;
                self.set(&[(&["paid_keys"], Some(json!(wanted)))], true, |view| {
                    view.paid_keys().value == wanted
                })
            }
            Change::Rule {
                target,
                task,
                state,
            } => self.rule(target, task, *state),
            Change::TaskChoice { task, choice } => self.task_choice(task, choice),
            Change::TaskOrder { task, order } => self.task_order(task, order),
            Change::BelowBar { task, action } => {
                self.known_task(task)?;
                self.editable("consumers")?;
                let wanted: crate::config_policy::BelowBarPolicy = known_value(action)?;
                self.set(
                    &[(&["consumers", task, "below_bar"], Some(json!(wanted)))],
                    true,
                    |view| view.below_bar(task).value == wanted,
                )
            }
            Change::Speed { task, speed } => {
                self.known_task(task)?;
                self.editable("consumers")?;
                let wanted: crate::tier_settings::Tier = known_value(speed)?;
                self.set(
                    &[(&["consumers", task, "service_tier"], Some(json!(wanted)))],
                    true,
                    |view| {
                        // Without a speed for the task, a model's or plan's own
                        // speed applies, which may differ from the standard one.
                        view.speed(task).value == wanted
                            && (view.policy(task).service_tier.is_some()
                                || !entity_speeds(view.draft.config()))
                    },
                )
            }
            Change::KeepFree { plan, percent } => {
                self.known_plan(plan)?;
                self.editable("providers")?;
                let wanted = percent
                    .as_f64()
                    .filter(|percent| (0.0..=100.0).contains(percent))
                    .ok_or(ChangeProblem::UnknownValue)?;
                self.set(
                    &[(
                        &["providers", plan, "keep_free_percent"],
                        Some(json!(percent)),
                    )],
                    true,
                    |view| view.keep_free(plan).value == wanted,
                )
            }
            Change::Strategy { plan, strategy } => {
                let wanted: striatum_core::accounts::AccountStrategy = known_value(strategy)?;
                let plan = plan.as_deref();
                let own;
                let field: &[&str] = match plan {
                    Some(plan) => {
                        self.known_plan(plan)?;
                        own = ["providers", plan, "accounts", "strategy"];
                        &own
                    }
                    None => &["accounts", "strategy"],
                };
                self.editable(field[0])?;
                self.set(&[(field, Some(json!(wanted)))], true, |view| {
                    view.strategy(plan).value == wanted
                })
            }
            Change::AccountOrder { plan, account_ids } => {
                self.known_plan(plan)?;
                self.editable("providers")?;
                if account_ids.iter().any(|id| id.trim().is_empty()) {
                    return Err(ChangeProblem::UnknownValue.into());
                }
                self.set(
                    &[(
                        &["providers", plan, "accounts", "order"],
                        Some(json!(account_ids)),
                    )],
                    true,
                    |view| view.account_order(plan).value == *account_ids,
                )
            }
            Change::PaidAutomatic { plan, on }
            | Change::PaidChoice {
                plan,
                on: on @ true,
            } => self.paid_automatic(plan, *on),
            Change::PaidChoice { plan, on: false } => self.decline_paid(plan),
            Change::PanelSeats {
                task,
                class,
                wanted,
            } => self.panel_seats(task, class, *wanted),
            // `Draft::change` takes these apart before it gets here.
            Change::QuickSetup(_) => Err(ChangeProblem::CannotApply.into()),
            Change::Reset { task, model, plan } => match (task, model, plan) {
                (Some(task), None, None) => self.reset_task(task),
                (None, Some(model), None) => {
                    self.known_model(model)?;
                    self.reset_rules(&Target::Model(model.clone()), &[], |_| true)
                }
                (None, None, Some(plan)) => {
                    self.known_plan(plan)?;
                    self.reset_rules(
                        &Target::Plan(plan.clone()),
                        &[
                            &["providers", plan, "keep_free_percent"],
                            &["providers", plan, "accounts", "strategy"],
                            &["providers", plan, "accounts", "order"],
                        ],
                        |_| true,
                    )
                }
                _ => Err(ChangeProblem::Malformed.into()),
            },
        }
    }

    /// Set a field of the user document, or remove it with the entries that
    /// removal leaves empty. An entry that was already empty in the saved file
    /// stays. So does an emptied top-level map, unless the draft created it or
    /// it hides a value set for all computers; `keep_map` keeps it even then.
    pub(super) fn put(
        &self,
        user: &mut Value,
        keys: &[&str],
        value: Option<Value>,
        keep_map: bool,
    ) {
        let (field, parents) = keys.split_last().expect("a field has a name");
        if let Some(value) = value {
            let mut at = user;
            for key in parents {
                at = at
                    .as_object_mut()
                    .expect("validated settings hold entries in objects")
                    .entry(*key)
                    .or_insert_with(|| json!({}));
            }
            at.as_object_mut()
                .expect("validated settings hold fields in objects")
                .insert((*field).into(), value);
            return;
        }
        let remove = |user: &mut Value, keys: &[&str]| {
            let (key, parents) = keys.split_last()?;
            user.pointer_mut(&super::draft::path(parents))?
                .as_object_mut()?
                .remove(*key)
        };
        if remove(user, keys).is_none() {
            return;
        }
        let saved = &self.draft.saved;
        for depth in (1..keys.len()).rev() {
            let entry = &keys[..depth];
            let pointer = super::draft::path(entry);
            let is_empty = |value: &Value| value.as_object().is_some_and(|entry| entry.is_empty());
            if !user.pointer(&pointer).is_some_and(is_empty)
                || saved.user.pointer(&pointer).is_some_and(is_empty)
            {
                return;
            }
            if depth == 1
                && (keep_map || (saved.user.get(entry[0]).is_some() && !saved.in_fleet(entry[0])))
            {
                return;
            }
            remove(user, entry);
        }
    }

    /// The values of `keep_map` in [`Self::put`] that can differ.
    pub(super) fn map_choices(&self) -> impl Iterator<Item = bool> {
        let fleet = self.draft.saved.fleet.is_some();
        [false, true]
            .into_iter()
            .filter(move |keep_map| fleet || !keep_map)
    }

    /// Give fields new values, and return the first result for which `holds`
    /// is true: the draft as it is, the fields as saved, without own values
    /// (only with `may_inherit`), and with the wanted values.
    pub(super) fn set(
        &self,
        fields: &[Field<'_>],
        may_inherit: bool,
        holds: impl Fn(View<'_>) -> bool,
    ) -> Result<Draft, Refusal> {
        if holds(self.view()) {
            return Ok(self.draft.clone());
        }
        let saved = |keys: &[&str]| {
            self.draft
                .saved
                .user
                .pointer(&super::draft::path(keys))
                .cloned()
        };
        let mut attempts: Vec<Vec<Option<Value>>> =
            vec![fields.iter().map(|(keys, _)| saved(keys)).collect()];
        if may_inherit {
            attempts.push(vec![None; fields.len()]);
        }
        attempts.push(fields.iter().map(|(_, value)| value.clone()).collect());
        let mut refusal = Refusal::from(ChangeProblem::CannotApply);
        for values in attempts {
            // Removing the last own field of a map brings back the values set
            // for all computers. When they don't fit, keep the map as an own
            // empty one.
            for keep_map in self.map_choices() {
                let mut user = self.draft.user.clone();
                for ((keys, _), value) in fields.iter().zip(&values) {
                    self.put(&mut user, keys, value.clone(), keep_map);
                }
                match Draft::with_user(&self.draft.saved, self.draft.edits(), user) {
                    Ok(next) if holds(View::new(&next, self.subjects)) => return Ok(next),
                    Ok(_) => {}
                    Err(error) => refusal = error,
                }
            }
        }
        Err(refusal)
    }

    /// Refuse a choice or an order for a task that can't have one.
    fn chooses(&self, task: &str) -> Result<(), ChangeProblem> {
        self.known_task(task)?;
        match self.view().choice(task).locked {
            Some(Locked::ChosenInChat) => Err(ChangeProblem::ChosenInChat),
            Some(Locked::SetForAllComputers) => Err(ChangeProblem::SetForAllComputers),
            _ if !panel_classes(task).is_empty() => Err(ChangeProblem::NoChoice),
            _ if self.view().policy(task).pin.is_some() => Err(ChangeProblem::FixedModel),
            _ => Ok(()),
        }
    }

    fn task_choice(&self, task: &str, choice: &str) -> Result<Draft, Refusal> {
        self.chooses(task)?;
        let wanted: Choice = known_value(choice)?;
        let mode = match wanted {
            Choice::Automatic => "demand",
            Choice::Order => {
                if self.view().order(task).value.is_empty() {
                    return Err(ChangeProblem::OrderEmpty.into());
                }
                "ladder"
            }
            Choice::Panel | Choice::Chat => return Err(ChangeProblem::UnknownValue.into()),
        };
        self.set(
            &[(&["consumers", task, "mode"], Some(json!(mode)))],
            false,
            |view| view.choice(task).value == wanted,
        )
    }

    fn task_order(&self, task: &str, order: &[String]) -> Result<Draft, Refusal> {
        self.chooses(task)?;
        if order.is_empty() {
            return Err(ChangeProblem::OrderEmpty.into());
        }
        if order
            .iter()
            .any(|entry| cortexkit_role_routing::select::RouteRef::parse_pin(entry).is_none())
        {
            return Err(ChangeProblem::OrderInvalid.into());
        }
        self.set(
            &[
                (&["consumers", task, "ladder"], Some(json!(order))),
                (&["consumers", task, "mode"], Some(json!("ladder"))),
            ],
            true,
            |view| {
                // Only an order from the settings may use models that otherwise
                // run just when named; one a module declares may not.
                let policy = view.policy(task);
                policy.operator_ladder() && policy.ladder.as_deref() == Some(order)
            },
        )
    }

    fn panel_seats(&self, task: &str, class: &str, wanted: u64) -> Result<Draft, Refusal> {
        self.known_task(task)?;
        let (class, key) = panel_classes(task)
            .into_iter()
            .find(|(_, key)| *key == class)
            .ok_or(ChangeProblem::UnknownClass)?;
        self.editable("panels")?;
        let policy = class_policy(self.draft, class);
        let top_k = usize::try_from(wanted)
            .ok()
            .filter(|wanted| *wanted <= MOST_SEATS)
            .and_then(|wanted| wanted.checked_sub(policy.extra))
            .filter(|top_k| *top_k > 0)
            .ok_or(ChangeProblem::SeatsOutOfRange)?;
        if top_k == policy.top_k {
            return Ok(self.draft.clone());
        }
        let entry: &[&str] = &["panels", key];
        let pointer = super::draft::path(entry);
        let mut user = self.draft.user.clone();
        let policy = ClassPanelPolicy { top_k, ..policy };
        if self.draft.saved.user.pointer(&pointer).is_none()
            && policy == ClassPanelPolicy::default_for_class(class)
        {
            self.put(&mut user, entry, None, false);
        } else if user.pointer(&pointer).is_some() {
            self.put(
                &mut user,
                &["panels", key, "top_k"],
                Some(json!(top_k)),
                false,
            );
        } else {
            // An entry replaces the built-in policy as a whole, so it has to
            // repeat the parts that stay.
            let mut fields = Map::from_iter([
                ("top_k".to_owned(), json!(policy.top_k)),
                ("by".to_owned(), json!(policy.by)),
                ("extra".to_owned(), json!(policy.extra)),
            ]);
            if let Some(extra_by) = policy.extra_by {
                fields.insert("extra_by".into(), json!(extra_by));
            }
            if let Some(floor) = policy.floor {
                fields.insert("floor".into(), json!(floor));
            }
            self.put(&mut user, entry, Some(Value::Object(fields)), false);
        }
        let next = Draft::with_user(&self.draft.saved, self.draft.edits(), user)?;
        if class_policy(&next, class) != policy {
            return Err(ChangeProblem::CannotApply.into());
        }
        Ok(next)
    }

    fn reset_task(&self, task: &str) -> Result<Draft, Refusal> {
        self.known_task(task)?;
        self.editable("consumers")?;
        let mut user = self.draft.user.clone();
        for field in ["mode", "ladder", "below_bar", "service_tier"] {
            self.put(&mut user, &["consumers", task, field], None, false);
        }
        Draft::with_user(&self.draft.saved, self.draft.edits(), user)
    }

    fn rule(&self, target: &Target, task: &str, choice: RuleChoice) -> Result<Draft, Refusal> {
        self.known_task(task)?;
        match target {
            Target::Model(model) => {
                self.known_model(model)?;
                self.editable("models")?;
            }
            Target::Plan(plan) => {
                self.known_plan(plan)?;
                self.editable("providers")?;
            }
        }
        let rules = self.rules();
        let before = self.draft.config();
        let Some(after) = rules.choose(before, target, task, choice)? else {
            return Ok(self.draft.clone());
        };
        let after = rules.carry(before, after, target.key())?;
        // `choose` read the state back already. After the edits are written
        // it is needed again when values set for all computers come back.
        let billing = self.subjects.billing(target.key());
        let wanted = state(&after, target, task, billing);
        self.write_rules(target, &after, &[], |config| {
            choice == RuleChoice::Inherit || state(config, target, task, billing) == wanted
        })
    }

    fn paid_automatic(&self, plan: &str, on: bool) -> Result<Draft, Refusal> {
        self.known_plan(plan)?;
        self.editable("providers")?;
        let now = self
            .view()
            .paid_automatic(plan)
            .ok_or(ChangeProblem::NotPaid)?;
        if now.value == on {
            return Ok(self.draft.clone());
        }
        let before = self.draft.config();
        let saved = self
            .saved
            .config()
            .rules_at(plan)
            .and_then(|rules| rules.pin_only);
        for pin_only in [saved, None, Some(!on)] {
            let named_only = pin_only.unwrap_or(true);
            if named_only == on {
                continue;
            }
            let mut rules = before.rules_at(plan).cloned().unwrap_or_default();
            rules.pin_only = pin_only;
            let after = self
                .rules()
                .carry(before, before.with_rules_at(plan, rules), plan)?;
            let target = Target::Plan(plan.into());
            let next = self.write_rules(&target, &after, &[], |_| true)?;
            if View::new(&next, self.subjects)
                .paid_automatic(plan)
                .is_some_and(|setting| setting.value == on)
            {
                return Ok(next);
            }
        }
        Err(ChangeProblem::CannotApply.into())
    }

    /// Save that no task may use a paid plan by itself.
    ///
    /// An empty `automatic_for` says that and leaves the built-in rule in
    /// force. `pin_only: true` would also stop what that rule allows: models of
    /// the same provider that run without a login, and a key that a
    /// subscription covers later.
    fn decline_paid(&self, plan: &str) -> Result<Draft, Refusal> {
        self.known_plan(plan)?;
        self.editable("providers")?;
        self.view()
            .paid_automatic(plan)
            .ok_or(ChangeProblem::NotPaid)?;
        let before = self.draft.config();
        let mut rules = before.rules_at(plan).cloned().unwrap_or_default();
        if rules.pin_only == Some(false) {
            // A "yes", from this draft or saved. Only a saved `true` is a rule
            // that this answer has to bring back.
            rules.pin_only = self
                .saved
                .config()
                .rules_at(plan)
                .and_then(|rules| rules.pin_only)
                .filter(|named_only| *named_only);
        }
        rules.automatic_for = Some(Vec::new());
        let after = self
            .rules()
            .carry(before, before.with_rules_at(plan, rules.clone()), plan)?;
        self.write_rules(&Target::Plan(plan.into()), &after, &[], |config| {
            config.rules_at(plan).is_some_and(|written| {
                written.automatic_for == rules.automatic_for && written.pin_only == rules.pin_only
            })
        })
    }

    pub(super) fn reset_rules(
        &self,
        target: &Target,
        others: &[&[&str]],
        holds: impl Fn(&LiveConfig) -> bool,
    ) -> Result<Draft, Refusal> {
        self.editable(map_of(target.key()))?;
        let before = self.draft.config();
        let mut own = before.rules_at(target.key()).cloned().unwrap_or_default();
        own.pin_only = None;
        own.only_for = None;
        own.not_for = None;
        own.pin_only_for = None;
        own.automatic_for = None;
        let after = self.rules().carry(
            before,
            before.with_rules_at(target.key(), own),
            target.key(),
        )?;
        self.write_rules(target, &after, others, holds)
    }

    /// Write the rules that `after` changed at `target` and below it into the
    /// user settings, remove `others`, and check that the edited settings give
    /// exactly the states of `after`.
    pub(super) fn write_rules(
        &self,
        target: &Target,
        after: &LiveConfig,
        others: &[&[&str]],
        holds: impl Fn(&LiveConfig) -> bool,
    ) -> Result<Draft, Refusal> {
        let before = self.draft.config();
        let mut entries = self.rules().entries_below(before, target.key());
        entries.push(target.key().into());
        let mut fields: Vec<([&str; 3], Option<Value>)> = Vec::new();
        for key in &entries {
            let map = map_of(key);
            let (old, new) = (before.rules_at(key), after.rules_at(key));
            let mut field = |name: &'static str, old: Option<Value>, new: Option<Value>| {
                debug_assert!(is_rule_field(name));
                if old != new {
                    fields.push(([map, key, name], new));
                }
            };
            field(
                PIN_ONLY,
                old.and_then(|rules| rules.pin_only).map(Value::from),
                new.and_then(|rules| rules.pin_only).map(Value::from),
            );
            for list in LISTS {
                field(
                    list.field(),
                    old.and_then(|rules| list.of(rules))
                        .map(|names| json!(names)),
                    new.and_then(|rules| list.of(rules))
                        .map(|names| json!(names)),
                );
            }
        }
        for ([map, ..], _) in &fields {
            self.editable(map)?;
        }
        // Write values before removing others, so an entry that only changes
        // which fields it has is never empty in between.
        fields.sort_by_key(|(_, value)| value.is_none());
        for keep_map in self.map_choices() {
            let mut user = self.draft.user.clone();
            for (keys, value) in &fields {
                self.put(&mut user, keys, value.clone(), keep_map);
            }
            for keys in others {
                self.put(&mut user, keys, None, keep_map);
            }
            let next = Draft::with_user(&self.draft.saved, self.draft.edits(), user)?;
            // Removing the last own field of a map brings back the whole map
            // set for all computers, with rules for any target and task. That
            // is what removing an own setting means, so only the requested
            // cell is checked then and `Changes::rules` lists the others.
            let returned = ["models", "providers"]
                .into_iter()
                .any(|map| !self.draft.from_fleet(map) && next.from_fleet(map));
            let config = next.config();
            let confirmed = returned
                || entries.iter().all(|key| {
                    let target = if key.contains('/') {
                        Target::Model(key.clone())
                    } else {
                        Target::Plan(key.clone())
                    };
                    let billing = self.subjects.billing(key);
                    self.names.tasks.iter().all(|task| {
                        state(config, &target, task, billing)
                            == state(after, &target, task, billing)
                    })
                });
            if confirmed && holds(config) {
                return Ok(next);
            }
        }
        Err(ChangeProblem::CannotApply.into())
    }
}

/// The settings map that holds the entry for a rule target.
pub(super) fn map_of(key: &str) -> &'static str {
    if key.contains('/') {
        "models"
    } else {
        "providers"
    }
}

/// Whether a model or plan sets a speed of its own.
fn entity_speeds(config: &LiveConfig) -> bool {
    config
        .provider_keys()
        .chain(config.model_keys())
        .any(|key| {
            config
                .rules_at(key)
                .is_some_and(|rules| rules.service_tier.is_some())
        })
}
