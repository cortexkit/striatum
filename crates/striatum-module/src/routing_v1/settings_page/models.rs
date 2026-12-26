//! The models this computer can run or the settings name, and what each task
//! may do with them.

use super::tasks::{Answers, Kind, Task};
use super::*;
use crate::account_selection::ClassContext;
use crate::config_overrides::LiveConfig;
use crate::routing_v1::task_preview::Reach;
use crate::settings_page::{Billing, CellState, Pickable, Source, Subjects, Target};
use cortexkit_role_routing::select::RouteRef;
use striatum_core::billing::RouteBilling;
use striatum_core::{ModelFact, ScoreProvenance};

/// Why a model can't run for a task, whatever its state there.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub(super) enum Fixed {
    NoScore,
    NoSignIn,
    NotServed,
    Retired,
}

impl Fixed {
    pub fn code(self) -> &'static str {
        match self {
            Self::NoScore => "no_score",
            Self::NoSignIn => "no_sign_in",
            Self::NotServed => "not_served",
            Self::Retired => "retired",
        }
    }
}

#[derive(Clone, Copy, Serialize)]
pub(super) struct Scores {
    pub iq: f64,
    pub eq: f64,
}

/// One model with the facts selection has about it.
pub(super) struct Model {
    /// `None` for a model that only the settings name.
    fact: Option<ModelFact>,
    billing: RouteBilling,
    key_plan_covered: bool,
    keyless: bool,
    free: bool,
    /// A sign-in or key for the provider is here.
    signed_in: bool,
    served: bool,
    served_for_decisions: bool,
    name: Option<String>,
    variants: Vec<String>,
}

impl Model {
    pub fn scores(&self) -> Option<Scores> {
        self.fact
            .as_ref()
            .filter(|fact| fact.score_provenance != ScoreProvenance::Unscored)
            .map(|fact| Scores {
                iq: fact.scores.elo,
                eq: fact.scores.eq,
            })
    }

    fn fixed(&self, decision: bool) -> Option<Fixed> {
        let Some(fact) = &self.fact else {
            return Some(if self.signed_in {
                Fixed::NotServed
            } else {
                Fixed::NoSignIn
            });
        };
        let served = if decision {
            self.served_for_decisions
        } else {
            self.served
        };
        if fact.decommissioned || fact.is_deprecated_upstream() {
            Some(Fixed::Retired)
        } else if !self.signed_in && !self.keyless {
            Some(Fixed::NoSignIn)
        } else if !served
            || striatum_core::model_facts::llm_classification_rejection(fact, decision).is_some()
        {
            Some(Fixed::NotServed)
        } else if !decision && fact.score_provenance == ScoreProvenance::Unscored {
            // An exact decision model needs no chat score.
            Some(Fixed::NoScore)
        } else {
            None
        }
    }

    /// Whether some task could use it. A missing score doesn't count: the
    /// person sees the model and what it lacks.
    fn listed(&self, decisions: bool) -> bool {
        matches!(self.fixed(false), None | Some(Fixed::NoScore))
            || (decisions && self.fixed(true).is_none())
    }

    pub fn runs(&self) -> bool {
        self.fixed(false).is_none()
    }

    /// The catalog marks interruptible and regional variants. They run only
    /// when named, and no setting changes that.
    fn only_named(&self) -> bool {
        self.fact.as_ref().is_some_and(|fact| fact.named_only)
    }

    fn billing(&self) -> Billing {
        Billing {
            plane: self
                .fact
                .as_ref()
                .and_then(|fact| fact.billing_plane.clone()),
            key_plan_covered: self.key_plan_covered,
            free: self.free,
            plan_class: None,
        }
    }
}

/// One provider with a sign-in or key here.
pub(super) struct Plan {
    pub accounts: Vec<Account>,
    pub billing: RouteBilling,
}

pub(super) struct Account {
    pub id: String,
    /// The vault's name for the login: its email, else its organization.
    pub label: Option<String>,
    /// Why no login of this account can be used, as the vault says it.
    pub condition: Option<String>,
}

/// The tasks, models and plans on the page, with what selection knows of them.
pub(super) struct Known {
    pub subjects: Subjects,
    pub models: BTreeMap<String, Model>,
    pub plans: BTreeMap<String, Plan>,
    pub classes: ClassContext,
    /// Every catalog row, to read order entries as selection does.
    facts: Vec<ModelFact>,
}

impl Known {
    pub fn read(
        config: &LiveConfig,
        registry: &crate::routing_v1::consumers::Registry,
        tasks: &[Task],
        inputs: &select::RequestInputs,
        accounts: &crate::account_selection::Sweep,
        deps: &Deps<'_>,
    ) -> Result<Self, Refusal> {
        let priced = inputs.priced_routes(deps, accounts)?;
        let (classes, routes) = (priced.classes, priced.routes);
        let grouped = super::super::account_choices::grouped(&classes.credentials, &classes.quota);
        let names = classes.credentials.catalog_snapshot.clone();
        let reasoning = inputs.catalog_snapshot.reasoning.clone();
        let facts: Vec<ModelFact> = routes.iter().map(|route| route.fact.clone()).collect();
        let mut variants: BTreeMap<String, Vec<usize>> = BTreeMap::new();
        for (at, fact) in facts.iter().enumerate() {
            variants
                .entry(format!("{}/{}", fact.provider_id, fact.model_id))
                .or_default()
                .push(at);
        }
        let decisions = tasks.iter().any(|task| task.kind == Kind::Decision);
        let mut models: BTreeMap<String, Model> = BTreeMap::new();
        for (id, rows) in &variants {
            // The row without an effort speaks for the model, as in a pin.
            let at = rows
                .iter()
                .copied()
                .find(|at| facts[*at].variant.is_none())
                .unwrap_or(rows[0]);
            let (route, fact) = (&routes[at], &facts[at]);
            models.insert(
                id.clone(),
                Model {
                    billing: route.billing,
                    key_plan_covered: route.key_plan_covered,
                    keyless: route.keyless,
                    free: route.free,
                    signed_in: grouped.contains_key(&fact.provider_id),
                    served: route.served,
                    served_for_decisions: route.served_for_decisions,
                    name: None,
                    variants: Vec::new(),
                    fact: Some(fact.clone()),
                },
            );
        }
        let plan_billing = grouped
            .iter()
            .map(|(provider, logins)| {
                let borrows = inputs.catalog_targets.contains_key(provider);
                let class = plan_class(provider, logins, &models, config, borrows);
                (provider.clone(), class)
            })
            .collect::<BTreeMap<_, _>>();
        let named = named(config, tasks, &models, &facts);
        models.retain(|id, model| named.contains(id) || model.listed(decisions));
        for id in named {
            let provider = id.split('/').next().unwrap_or_default();
            let signed_in = grouped.contains_key(provider);
            models.entry(id).or_insert(Model {
                fact: None,
                billing: RouteBilling::PayPerToken,
                key_plan_covered: false,
                keyless: false,
                free: false,
                signed_in,
                served: false,
                served_for_decisions: false,
                name: None,
                variants: Vec::new(),
            });
        }
        for (id, model) in &mut models {
            let key = striatum_core::score_alias::catalog_key(&inputs.catalog_targets, id);
            model.name = names
                .as_ref()
                .and_then(|snapshot| snapshot.model_name(&key))
                .map(str::to_owned);
            let Some((provider, name)) = id.split_once('/') else {
                continue;
            };
            let published = reasoning.as_deref().and_then(|catalog| {
                crate::variant_policy::published(catalog, &inputs.catalog_targets, provider, name)
            });
            let rows: Vec<&ModelFact> = variants
                .get(id)
                .into_iter()
                .flatten()
                .map(|at| &facts[*at])
                .collect();
            model.variants = crate::head_choices::supported_variants(published, &rows);
        }
        let mut plans = BTreeMap::new();
        for (provider, logins) in grouped {
            let billing = plan_billing[&provider].0;
            let accounts = logins
                .into_iter()
                .map(|(id, logins)| Account {
                    id,
                    label: logins
                        .iter()
                        .find_map(|row| row.email.clone())
                        .or_else(|| logins.iter().find_map(|row| row.org_name.clone())),
                    condition: logins
                        .iter()
                        .map(|row| row.condition.as_ref().map(|c| c.reason.clone()))
                        .collect::<Option<Vec<_>>>()
                        .and_then(|reasons| reasons.into_iter().next()),
                })
                .collect();
            plans.insert(provider, Plan { accounts, billing });
        }
        let subjects = Subjects {
            tasks: registry
                .names()
                .into_iter()
                .map(|name| {
                    let ladder = tasks
                        .iter()
                        .find(|task| task.id == name)
                        .and_then(|task| task.ladder.clone());
                    (name, ladder)
                })
                .collect(),
            models: models
                .iter()
                .map(|(id, model)| (id.clone(), model.billing()))
                .collect(),
            unread: plan_billing
                .keys()
                .filter(|provider| {
                    !crate::subscription_economics::quota_was_read(&classes.quota, provider)
                })
                .cloned()
                .collect(),
            plans: plan_billing
                .into_iter()
                .map(|(provider, (class, mut billing))| {
                    billing.plan_class = Some(class);
                    (provider, billing)
                })
                .collect(),
        };
        Ok(Self {
            subjects,
            models,
            plans,
            classes,
            facts,
        })
    }

    pub fn fixed(&self, model: &str, kind: Kind) -> Option<Fixed> {
        self.models
            .get(model)
            .map_or(Some(Fixed::NotServed), |known| {
                known.fixed(kind == Kind::Decision)
            })
    }

    /// The model and effort an order entry names.
    pub fn entry(&self, value: &str) -> RouteRef {
        read_entry(value, &self.facts)
    }

    /// The models a chat task can pick by itself as soon as its rules allow it.
    pub fn pickable(&self) -> Vec<Pickable<'_>> {
        self.models
            .iter()
            .filter(|(_, model)| model.runs() && !model.only_named())
            .map(|(id, model)| Pickable {
                id,
                keyless: model.keyless,
            })
            .collect()
    }

    /// The models of one plan that chat tasks can run.
    pub fn running<'a>(&'a self, plan: &'a str) -> impl Iterator<Item = &'a str> {
        self.models.iter().filter_map(move |(id, known)| {
            let (provider, model) = id.split_once('/')?;
            (provider == plan && matches!(known.fixed(false), None | Some(Fixed::NoScore)))
                .then_some(model)
        })
    }
}

fn read_entry(value: &str, facts: &[ModelFact]) -> RouteRef {
    crate::work_model_pin::parse_pin(value, facts).unwrap_or_else(|| {
        let (provider, model) = value.split_once('/').unwrap_or((value, ""));
        RouteRef {
            provider: provider.into(),
            model: model.into(),
            variant: None,
        }
    })
}

/// Every model the settings or an order name. A settings key can also be the
/// start of several model ids; those models are listed on their own.
fn named(
    config: &LiveConfig,
    tasks: &[Task],
    models: &BTreeMap<String, Model>,
    facts: &[ModelFact],
) -> BTreeSet<String> {
    let mut named = BTreeSet::new();
    let id = |entry: &str| {
        let route = read_entry(entry, facts);
        format!("{}/{}", route.provider, route.model)
    };
    for key in config.model_keys().filter(|key| key.contains('/')) {
        // A key can also name one effort of a model, after another slash.
        let above = key.rsplit_once('/').map_or("", |(above, _)| above);
        let start = format!("{key}/");
        if models.contains_key(key) {
            named.insert(key.clone());
        } else if models.contains_key(above) {
            named.insert(above.to_owned());
        } else if !models
            .range(start.clone()..)
            .next()
            .is_some_and(|(id, _)| id.starts_with(&start))
        {
            named.insert(key.clone());
        }
    }
    for task in tasks {
        let policy = config.consumer_policy(&task.id, &Default::default(), &Default::default());
        let ladder = policy.ladder.as_ref().or(task.ladder.as_ref());
        named.extend(ladder.into_iter().flatten().map(|entry| id(entry)));
    }
    named
}

/// A subscription takes precedence, then metered use, then free use. Include
/// decision models even if no installed task uses them or they can't run chat.
/// Individual models keep their own billing. Without a model that a task could
/// use, the logins decide, as they do for a route no setting names.
fn plan_class(
    provider: &str,
    logins: &BTreeMap<String, Vec<&cortexkit_claustrum_client::ListedCredential>>,
    models: &BTreeMap<String, Model>,
    config: &LiveConfig,
    borrows_models: bool,
) -> (RouteBilling, Billing) {
    let rank = |billing: RouteBilling| match billing {
        RouteBilling::Subscription => 0,
        RouteBilling::PayPerToken => 1,
        RouteBilling::Free => 2,
    };
    let start = format!("{provider}/");
    let typical = models
        .range(start.clone()..)
        .take_while(|(id, _)| id.starts_with(&start))
        .map(|(_, model)| model)
        .filter(|model| model.listed(true))
        .min_by_key(|model| rank(model.billing));
    if let Some(model) = typical {
        return (model.billing, model.billing());
    }
    let specs = &config.compiled_routing_policy().subscription;
    let covered = !borrows_models
        && logins
            .values()
            .flatten()
            .any(|row| crate::plan_coverage::row_plan_covered(specs, provider, row));
    let billing = if covered {
        RouteBilling::Subscription
    } else {
        RouteBilling::PayPerToken
    };
    (billing, Billing::default())
}

#[derive(Serialize)]
pub(super) struct Row {
    id: String,
    name: Option<String>,
    plan: String,
    scores: Option<Scores>,
    variants: Vec<String>,
    tasks: BTreeMap<String, Cell>,
}

#[derive(Serialize)]
struct Cell {
    state: CellState,
    source: Source,
    locked: Option<Locked>,
    reach: Option<ReachOut>,
    fixed: Option<Fixed>,
}

#[derive(Serialize)]
struct ReachOut {
    iq: u8,
    eq: u8,
}

pub(super) fn rows(shown: &Shown, view: &View<'_>, answers: &Answers) -> Vec<Row> {
    let reach = reaches(answers);
    shown
        .known
        .models
        .iter()
        .map(|(id, model)| {
            let target = Target::Model(id.clone());
            let only_named = model.only_named();
            let tasks = shown
                .tasks
                .iter()
                .map(|task| {
                    let cell = view.cell(&target, &task.id);
                    let (state, source) = match cell.state {
                        CellState::Automatic if only_named => (CellState::Named, Source::BuiltIn),
                        state => (state, cell.source),
                    };
                    let cell = Cell {
                        state,
                        source,
                        locked: cell.locked,
                        reach: reach
                            .get(&(task.id.as_str(), id.as_str()))
                            .map(|reach| ReachOut {
                                iq: reach.iq,
                                eq: reach.eq,
                            }),
                        fixed: model.fixed(task.kind == Kind::Decision),
                    };
                    (task.id.clone(), cell)
                })
                .collect();
            Row {
                id: id.clone(),
                name: model.name.clone(),
                plan: id.split('/').next().unwrap_or_default().to_owned(),
                scores: model.scores().filter(|_| shown.ready()),
                variants: model.variants.clone(),
                tasks,
            }
        })
        .collect()
}

/// How far each model reaches for each task. A model can have several rows in
/// the catalog, one per effort; the best one counts.
fn reaches(answers: &Answers) -> std::collections::HashMap<(&str, &str), Reach> {
    let mut found = std::collections::HashMap::new();
    for (task, answer) in answers {
        for candidate in answer
            .preview
            .iter()
            .flat_map(|preview| &preview.candidates)
        {
            let Some(reach) = candidate.reach else {
                continue;
            };
            // A route key is the model's id, with the effort after it.
            let end = candidate.provider.len() + 1 + candidate.model.len();
            let best = found
                .entry((task.as_str(), &candidate.route_key[..end]))
                .or_insert(reach);
            if (reach.iq, reach.eq) > (best.iq, best.eq) {
                *best = reach;
            }
        }
    }
    found
}
