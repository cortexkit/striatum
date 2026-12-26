//! Rule changes over generated settings. The states are compared with settings
//! compiled from the edited text, never with the code that chose the edits.

use serde_json::{json, Map, Value};

use super::test_support_tests::*;
use super::*;
use crate::config_overrides::LiveConfig;

/// A small fixed-seed generator: a failure names the settings that caused it.
pub(super) struct Random(pub(super) u64);

impl Random {
    pub(super) fn below(&mut self, limit: usize) -> usize {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        (self.0 >> 11) as usize % limit
    }

    pub(super) fn one_in(&mut self, chances: usize) -> bool {
        self.below(chances) == 0
    }
}

/// `work` and `work.a` can be requested although they have children; `group`
/// only ever appears in rule lists.
pub(super) const TASKS: [&str; 7] = [
    "work",
    "work.a",
    "work.a.one",
    "work.b",
    "group.x",
    "group.y",
    "solo",
];
const NAMES: [&str; 9] = [
    "work",
    "work.a",
    "work.a.one",
    "work.b",
    "group",
    "group.x",
    "group.y",
    "solo",
    "head",
];
pub(super) const MODELS: [&str; 6] = [
    "flat/m",
    "flat/vendor/deep~er",
    "toll/m",
    "toll/vendor/x",
    "covered/m",
    "flat/plain",
];
/// A prefix of nested ids can have rules of its own.
const PREFIX: &str = "flat/vendor";

pub(super) fn world() -> Subjects {
    let covered = Billing {
        key_plan_covered: true,
        ..paid()
    };
    let billing = |key: &str| match key.split('/').next().unwrap() {
        "toll" => paid(),
        "covered" => covered.clone(),
        _ => Billing::default(),
    };
    Subjects {
        tasks: TASKS.iter().map(|task| (task.to_string(), None)).collect(),
        models: MODELS
            .iter()
            .map(|model| (model.to_string(), billing(model)))
            .collect(),
        plans: ["flat", "toll", "covered"]
            .iter()
            .map(|plan| (plan.to_string(), billing(plan)))
            .collect(),
        unread: BTreeSet::new(),
    }
}

fn targets() -> Vec<Target> {
    ["flat", "toll", "covered"]
        .iter()
        .map(|plan| Target::Plan(plan.to_string()))
        .chain(MODELS.iter().map(|model| Target::Model(model.to_string())))
        .collect()
}

fn rules(random: &mut Random) -> Map<String, Value> {
    let mut rules = Map::new();
    for (field, chances) in [
        ("not_for", 2),
        ("pin_only_for", 3),
        ("automatic_for", 3),
        ("only_for", 5),
    ] {
        if random.one_in(chances) {
            let names: Vec<_> = NAMES
                .iter()
                .filter(|_| random.one_in(if field == "only_for" { 2 } else { 4 }))
                .collect();
            rules.insert(field.into(), json!(names));
        }
    }
    if random.one_in(3) {
        rules.insert("pin_only".into(), json!(random.one_in(2)));
    }
    if random.one_in(8) {
        rules.insert("subscription".into(), json!(random.one_in(2)));
    }
    rules
}

pub(super) fn settings(random: &mut Random) -> Value {
    let mut providers = Map::new();
    let mut models = Map::new();
    for plan in ["flat", "toll", "covered"] {
        if !random.one_in(4) {
            providers.insert(plan.into(), rules(random).into());
        }
    }
    for model in MODELS.iter().chain([&PREFIX]) {
        if *model != "flat/plain" && random.one_in(2) {
            models.insert(model.to_string(), rules(random).into());
        }
    }
    json!({"providers": providers, "models": models})
}

fn wire(target: &Target) -> Value {
    match target {
        Target::Model(model) => json!(model),
        Target::Plan(_) => json!(target),
    }
}

pub(super) fn rule(target: &Target, task: &str, state: &str) -> Change {
    change(json!({"kind": "rule", "target": wire(target), "task": task, "state": state}))
}

fn spelling(state: CellState) -> &'static str {
    match state {
        CellState::Automatic => "automatic",
        CellState::Named => "named",
        CellState::Never => "never",
    }
}

/// Automatic and named are the same thing for a chat.
fn listed(task: &str, state: CellState) -> CellState {
    if task == HEAD && state == CellState::Automatic {
        CellState::Named
    } else {
        state
    }
}

/// The state a model takes over: the one it has without an entry of its own.
fn taken_over(
    text: &str,
    edits: &[Edit],
    subjects: &Subjects,
    model: &str,
    task: &str,
) -> CellState {
    let mut document: Value = serde_json::from_str(text).unwrap();
    for edit in edits {
        let keys = super::draft::keys(&edit.path).unwrap();
        let (last, parents) = keys.split_last().unwrap();
        let mut at = &mut document;
        for key in parents {
            at = at
                .as_object_mut()
                .unwrap()
                .entry(key.clone())
                .or_insert_with(|| json!({}));
        }
        match &edit.set {
            Some(value) => at
                .as_object_mut()
                .unwrap()
                .insert(last.clone(), value.clone()),
            None => at.as_object_mut().unwrap().remove(last),
        };
    }
    let subscription = document["models"][model].get("subscription").cloned();
    if let Some(models) = document["models"].as_object_mut() {
        models.remove(model);
    }
    if let Some(subscription) = subscription {
        // Not one of the page's rules, so it stays when a rule is inherited.
        document["models"][model] = json!({"subscription": subscription});
    }
    let config: LiveConfig = delivered(Some(&document.to_string()), None, &[]);
    selected(&config, subjects, &Target::Model(model.into()), task)
}

#[test]
fn every_rule_change_is_refused_or_gives_the_state_in_the_delivered_settings() {
    const CLASSIFY: &str = "broca.classifier";
    let mut subjects = world();
    subjects.tasks.insert(CLASSIFY.into(), None);
    let mut random = Random(0x5eed_cafe_f00d_1234);
    let (mut applied, mut refused) = (0, std::collections::BTreeMap::new());
    for round in 0..10 {
        let mut text = settings(&mut random).to_string();
        if round % 2 == 1 {
            // Lists that name the classification task.
            text = text.replace(r#""solo""#, &format!(r#""{CLASSIFY}""#));
        }
        let draft = draft(&text);
        let before = delivered(Some(&text), None, &[]);
        for target in targets() {
            for task in TASKS.iter().chain([&HEAD, &"group", &CLASSIFY]) {
                for state in ["automatic", "named", "never", "inherit"] {
                    let case = || format!("{target:?} {task} {state}\n{text}");
                    let next = match draft.change(&subjects, &rule(&target, task, state)) {
                        Ok(next) => next,
                        Err(Refusal::InvalidChange { reason, reasons }) => {
                            assert!(
                                matches!(
                                    reason,
                                    ChangeProblem::BroaderTask
                                        | ChangeProblem::ModelRules
                                        | ChangeProblem::ChosenInChat
                                        | ChangeProblem::NothingToInherit
                                ) || (reason == ChangeProblem::UnknownTask
                                    && *task == "group"
                                    && !text.contains(r#""group""#)),
                                "{reason:?} {reasons:?} {}",
                                case()
                            );
                            *refused.entry(format!("{reason:?}")).or_insert(0) += 1;
                            continue;
                        }
                        Err(other) => panic!("{other:?} {}", case()),
                    };
                    applied += 1;
                    let after = delivered(Some(&text), None, next.edits());
                    let got = selected(&after, &subjects, &target, task);
                    let wanted = match (state, &target) {
                        ("automatic", _) => CellState::Automatic,
                        ("named", _) => CellState::Named,
                        ("never", _) => CellState::Never,
                        (_, Target::Model(model)) => {
                            taken_over(&text, next.edits(), &subjects, model, task)
                        }
                        _ => unreachable!(),
                    };
                    assert_eq!(
                        listed(task, got),
                        listed(task, wanted),
                        "{} {}",
                        edits(&next),
                        case()
                    );
                    for other in TASKS.iter().chain([&HEAD, &CLASSIFY]) {
                        if crate::config_policy::consumer_matches(task, other) {
                            continue;
                        }
                        assert_eq!(
                            selected(&after, &subjects, &target, other),
                            selected(&before, &subjects, &target, other),
                            "{other} changed: {} {}",
                            edits(&next),
                            case()
                        );
                    }
                }
            }
        }
    }
    assert!(applied > 1_800, "{applied} {refused:?}");
}

/// Whether the model's own entry says something about `task` that its plan's
/// entry does not, read from the settings text.
fn has_own_rule(text: &str, plan: &str, model: &str, task: &str) -> bool {
    let document: Value = serde_json::from_str(text).unwrap();
    let own = &document["models"][model];
    let plan = &document["providers"][plan];
    let named = |entry: &Value| {
        entry.as_array().map(|names| {
            names
                .iter()
                .any(|name| crate::config_policy::consumer_matches(name.as_str().unwrap(), task))
        })
    };
    let listed = |entry: &Value, task: &str| {
        entry.as_array().is_none_or(|names| {
            names
                .iter()
                .any(|name| crate::config_policy::consumer_matches(name.as_str().unwrap(), task))
        })
    };
    // An `only_for` narrower than the plan's keeps the model for its own tasks.
    let kept = !listed(&own["only_for"], task)
        && TASKS
            .iter()
            .chain([&HEAD])
            .any(|task| listed(&plan["only_for"], task) && !listed(&own["only_for"], task));
    kept || own.get("pin_only").is_some()
        || ["only_for", "not_for", "pin_only_for", "automatic_for"]
            .iter()
            .any(|field| {
                let default = *field == "only_for";
                named(&own[*field])
                    .is_some_and(|own| own != named(&plan[*field]).unwrap_or(default))
            })
}

/// Models follow their plan where they agreed with it and keep what differed.
#[test]
fn a_plan_change_reaches_exactly_the_models_that_followed_it() {
    let subjects = world();
    let mut random = Random(0x0dd_ba11);
    let (mut followed, mut kept) = (0, 0);
    for _ in 0..40 {
        let text = settings(&mut random).to_string();
        let draft = draft(&text);
        let before = delivered(Some(&text), None, &[]);
        for plan in ["flat", "toll", "covered"] {
            let target = Target::Plan(plan.into());
            for task in ["work.b", "group.x", "solo"] {
                for state in ["automatic", "named", "never"] {
                    let Ok(next) = draft.change(&subjects, &rule(&target, task, state)) else {
                        continue;
                    };
                    let after = delivered(Some(&text), None, next.edits());
                    // A model right below the plan, so no prefix is in between.
                    let model = Target::Model(format!("{plan}/m"));
                    let read = |config, target: &Target| selected(config, &subjects, target, task);
                    let (was, plan_was) = (read(&before, &model), read(&before, &target));
                    let expected = if was == plan_was {
                        if has_own_rule(&text, plan, &format!("{plan}/m"), task) {
                            continue;
                        }
                        followed += 1;
                        read(&after, &target)
                    } else {
                        kept += 1;
                        was
                    };
                    // Its own `subscription` mark changes the built-in rule
                    // for one model without being a rule of the page.
                    if text.contains("subscription") {
                        continue;
                    }
                    assert_eq!(
                        read(&after, &model),
                        expected,
                        "{plan} {task} {state} was {was:?}/{plan_was:?}: {}\n{text}",
                        edits(&next)
                    );
                }
            }
        }
    }
    assert!(followed > 300 && kept > 50, "{followed} {kept}");
}

#[test]
fn a_change_and_its_opposite_leave_no_edits() {
    let subjects = world();
    let mut undone = 0;
    let documents = [0xfeed_beef, 0x1ab, 0x3c0_ffee]
        .into_iter()
        .flat_map(|seed| {
            let mut random = Random(seed);
            std::iter::repeat_with(move || settings(&mut random)).take(24)
        });
    for document in documents {
        let text = document.to_string();
        let draft = draft(&text);
        for target in targets() {
            for task in TASKS {
                // A choice for a task with children reaches them too, so one
                // click can't take it back.
                if TASKS.iter().any(|other| below(other, task)) {
                    continue;
                }
                let was = spelling(selected(draft.config(), &subjects, &target, task));
                for state in ["automatic", "named", "never"] {
                    let Ok(next) = draft.change(&subjects, &rule(&target, task, state)) else {
                        continue;
                    };
                    let back = next
                        .change(&subjects, &rule(&target, task, was))
                        .unwrap_or_else(|error| {
                            panic!("{error:?} {target:?} {task} {state} {was}\n{text}")
                        });
                    assert_eq!(
                        edits(&back),
                        json!({}),
                        "{target:?} {task} {was} -> {state} ({}) -> {was}\n{text}",
                        edits(&next)
                    );
                    undone += usize::from(!next.edits().is_empty());
                }
            }
        }
    }
    assert!(undone > 3_000, "{undone}");
}

#[test]
fn two_changes_to_different_cells_give_the_same_edits_in_either_order() {
    let subjects = world();
    let mut random = Random(0xabad_1dea);
    let states = ["automatic", "named", "never"];
    let targets = targets();
    let mut compared = 0;
    for _ in 0..160 {
        let text = settings(&mut random).to_string();
        let draft = draft(&text);
        for _ in 0..40 {
            let mut pick = || {
                (
                    targets[random.below(targets.len())].clone(),
                    TASKS[random.below(TASKS.len())],
                    states[random.below(3)],
                )
            };
            let (a, b) = (pick(), pick());
            // A choice for a task also sets the tasks below it.
            let related = |x: &str, y: &str| x == y || below(x, y) || below(y, x);
            if related(a.1, b.1) {
                continue;
            }
            let both = |first: &(Target, &str, &str), second: &(Target, &str, &str)| {
                draft
                    .change(&subjects, &rule(&first.0, first.1, first.2))
                    .and_then(|next| next.change(&subjects, &rule(&second.0, second.1, second.2)))
            };
            let (Ok(ab), Ok(ba)) = (both(&a, &b), both(&b, &a)) else {
                continue;
            };
            compared += 1;
            assert_eq!(edits(&ab), edits(&ba), "{a:?} {b:?}\n{text}");
        }
    }
    assert!(compared > 1_000, "{compared}");
}

/// Allowing automatic use of a paid plan, and resetting a plan's own rules, both
/// change the plan for every task at once.
/// Each model must keep what differed from the plan and follow it otherwise.
#[test]
fn plan_wide_changes_reach_the_models_that_followed_the_plan() {
    let subjects = world();
    let mut random = Random(0x70_1155);
    let (mut switched, mut followed, mut kept) = (0, 0, 0);
    for _ in 0..200 {
        let text = settings(&mut random).to_string();
        let draft = draft(&text);
        let before = delivered(Some(&text), None, &[]);
        for plan in ["toll", "covered"] {
            let on = View::new(&draft, &subjects).paid_automatic(plan);
            let paid = |on: bool| change(json!({"kind": "paid_automatic", "plan": plan, "on": on}));
            let reset = change(json!({"kind": "reset", "plan": plan}));
            // The settings' own mark wins over what the key says.
            let document: Value = serde_json::from_str(&text).unwrap();
            let mark = document["providers"][plan]["subscription"].as_bool();
            let included = mark.unwrap_or(plan == "covered");
            assert_eq!(on.is_none(), included, "{plan}\n{text}");
            let mut cases = vec![(reset, None)];
            let answer = |on: bool| change(json!({"kind": "paid_choice", "plan": plan, "on": on}));
            if let Some(on) = on.map(|setting| setting.value) {
                cases.push((paid(!on), Some((paid(on), !on))));
                cases.extend([(answer(true), None), (answer(false), None)]);
            } else {
                for change in [paid(false), answer(false), answer(true)] {
                    let refused = draft.change(&subjects, &change);
                    assert_eq!(reason(refused), ChangeProblem::NotPaid, "{plan}\n{text}");
                }
            }
            for (value, undo) in cases {
                let next = match draft.change(&subjects, &value) {
                    Ok(next) => next,
                    Err(Refusal::InvalidChange {
                        reason: ChangeProblem::ModelRules,
                        ..
                    }) => continue,
                    Err(other) => panic!("{other:?} {value:?}\n{text}"),
                };
                let after = delivered(Some(&text), None, next.edits());
                if let Some((undo, on)) = undo {
                    switched += 1;
                    let now = View::new(&next, &subjects).paid_automatic(plan).unwrap();
                    assert_eq!(now.value, on, "{value:?}\n{text}");
                    let back = next.change(&subjects, &undo).unwrap();
                    assert_eq!(edits(&back), json!({}), "{value:?}\n{text}");
                }
                if text.contains("subscription") {
                    continue;
                }
                let (target, name) = (Target::Plan(plan.into()), format!("{plan}/m"));
                let model = Target::Model(name.clone());
                for task in TASKS.iter().chain([&HEAD]) {
                    let read = |config, target| selected(config, &subjects, target, task);
                    let was = read(&before, &model);
                    let expected = if was != read(&before, &target) {
                        kept += 1;
                        was
                    } else if has_own_rule(&text, plan, &name, task) {
                        continue;
                    } else {
                        followed += 1;
                        read(&after, &target)
                    };
                    assert_eq!(
                        read(&after, &model),
                        expected,
                        "{value:?} {task}: {}\n{text}",
                        edits(&next)
                    );
                }
            }
        }
    }
    assert!(
        switched > 80 && followed > 200 && kept > 100,
        "{switched} {followed} {kept}"
    );
}

/// Random clicks of every kind that touches rules, with answers about the paid
/// plan in between. A "no" stays until a click changes the list it is saved in,
/// and neither answer depends on what was pressed before.
#[test]
fn answers_about_a_paid_plan_hold_through_random_clicks() {
    let subjects = world();
    let mut random = Random(0x70_11ed);
    let targets = targets();
    let toll = Target::Plan("toll".into());
    let (mut allowed, mut declined, mut kept) = (0, 0, 0);
    for _ in 0..120 {
        let text = settings(&mut random).to_string();
        let mut draft = draft(&text);
        for _ in 0..12 {
            let task = TASKS[random.below(TASKS.len())];
            let target = targets[random.below(targets.len())].clone();
            let on = random.one_in(2);
            let click = match random.below(6) {
                0 | 1 => change(json!({"kind": "paid_choice", "plan": "toll", "on": on})),
                2 => change(json!({"kind": "paid_automatic", "plan": "toll", "on": on})),
                3 => change(json!({"kind": "keep_free", "plan": "toll", "percent": 7})),
                _ => rule(
                    &target,
                    task,
                    ["automatic", "named", "never"][random.below(3)],
                ),
            };
            let case = || format!("{click:?} on {}\n{text}", edits(&draft));
            let next = match draft.change(&subjects, &click) {
                Ok(next) => next,
                Err(Refusal::InvalidChange { .. }) => continue,
                Err(other) => panic!("{other:?} {}", case()),
            };
            let own = |draft: &Draft| {
                let config = delivered(Some(&text), None, draft.edits());
                let rules = config.rules_at("toll").cloned().unwrap_or_default();
                (rules.pin_only, rules.automatic_for)
            };
            let (before, after) = (own(&draft), own(&next));
            match &click {
                Change::PaidChoice { on: true, .. } => {
                    allowed += 1;
                    assert_eq!(after.0, Some(false), "{}", case());
                    let switch = json!({"kind": "paid_automatic", "plan": "toll", "on": true});
                    let switched = draft.change(&subjects, &change(switch)).unwrap();
                    assert_eq!(edits(&next), edits(&switched), "{}", case());
                }
                Change::PaidChoice { on: false, .. } => {
                    declined += 1;
                    assert_eq!(after.1, Some(vec![]), "{}", case());
                    assert_ne!(after.0, Some(false), "{}", case());
                    let config = delivered(Some(&text), None, next.edits());
                    for task in TASKS {
                        assert_ne!(
                            selected(&config, &subjects, &toll, task),
                            CellState::Automatic,
                            "{task} {}",
                            case()
                        );
                    }
                }
                Change::Rule {
                    target,
                    state: super::rules::RuleChoice::Automatic,
                    ..
                } if *target == toll => {}
                _ if before.1 == Some(vec![]) => {
                    kept += 1;
                    assert_eq!(after.1, Some(vec![]), "{}", case());
                }
                _ => {}
            }
            draft = next;
        }
    }
    assert!(
        allowed > 80 && declined > 80 && kept > 100,
        "{allowed} {declined} {kept}"
    );
}
