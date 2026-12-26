//! The three questions of the first-use assistant. What a draft does is read
//! from settings compiled from the edited text.

use std::collections::BTreeMap;

use serde_json::{json, Map, Value};

use super::property_tests::{rule, settings, world, Random, MODELS, TASKS};
use super::test_support_tests::*;
use super::*;
use crate::config_overrides::LiveConfig;
use crate::config_policy::{ConsumerLadderSource, ConsumerMode, ConsumerPolicy};

const STRONGEST: f64 = 2300.0;

/// Two subscriptions and a pay-per-use key.
fn plans() -> Subjects {
    let mut subjects = subjects();
    subjects.plans.insert("zeta".into(), Billing::default());
    subjects
        .models
        .insert("zeta/one".into(), Billing::default());
    subjects
}

fn try_answer(draft: &Draft, subjects: &Subjects, answers: Value) -> Result<Draft, Refusal> {
    let mut value = answers;
    value["kind"] = json!("quick_setup");
    let Change::QuickSetup(answers) = Change::parse(value)? else {
        panic!("another change was read");
    };
    draft
        .switch_plans(subjects, &answers)?
        .set_level_and_reserve(subjects, &answers, Some(STRONGEST))
}

fn answer(draft: &Draft, subjects: &Subjects, answers: Value) -> Draft {
    try_answer(draft, subjects, answers.clone())
        .unwrap_or_else(|error| panic!("{answers}: {error:?}"))
}

fn current(draft: &Draft, subjects: &Subjects) -> Value {
    json!(View::new(draft, subjects)
        .quick_setup(Some(STRONGEST))
        .unwrap())
}

fn is_on(draft: &Draft, subjects: &Subjects, plan: &str) -> bool {
    let answers = current(draft, subjects);
    let plans = answers["plans"].as_array().unwrap();
    let row = plans.iter().find(|row| row["id"] == plan).unwrap();
    row["on"].as_bool().unwrap()
}

/// The order a task would follow in delivered settings, or `None` when it
/// chooses automatically. `declared` is the order its module declares.
fn followed(
    config: &LiveConfig,
    task: &str,
    declared: Option<Vec<String>>,
) -> Option<(bool, Vec<String>)> {
    let request = ConsumerPolicy {
        mode: declared.as_ref().map(|_| ConsumerMode::Ladder),
        ladder: declared,
        ladder_source: Some(ConsumerLadderSource::Declaration),
        ..Default::default()
    };
    let policy = config.consumer_policy(task, &request, &BTreeMap::new());
    (policy.mode == Some(ConsumerMode::Ladder)).then(|| {
        (
            policy.operator_ladder(),
            policy.ladder.clone().unwrap_or_default(),
        )
    })
}

/// Generated rules with orders, reserves and a scale on top.
fn full_settings(random: &mut Random) -> Value {
    let mut document = settings(random);
    let mut consumers = Map::new();
    for task in TASKS.iter().chain([&"group"]) {
        let mut entry = Map::new();
        if random.one_in(3) {
            let mut order: Vec<String> = Vec::new();
            for _ in 0..1 + random.below(3) {
                let model = MODELS.iter().chain([&"side/m"]).nth(random.below(7));
                order.push(format!("{}:high", model.unwrap()));
            }
            entry.insert("ladder".into(), json!(order));
        }
        match random.below(5) {
            0 | 1 => entry.insert("mode".into(), json!("ladder")),
            2 => entry.insert("mode".into(), json!("demand")),
            _ => None,
        };
        if !entry.is_empty() {
            consumers.insert(task.to_string(), entry.into());
        }
    }
    document["consumers"] = consumers.into();
    for plan in ["flat", "side"] {
        if random.one_in(2) {
            document["providers"][plan]["keep_free_percent"] = json!(random.below(4) * 10);
        }
    }
    if random.one_in(2) {
        let scores = [2300, 2185, 2093, 2000, 2400];
        document["quality_at_100"] = json!(scores[random.below(scores.len())]);
    }
    document
}

/// The generated world with a second subscription.
fn wide_world() -> Subjects {
    let mut subjects = world();
    subjects.plans.insert("side".into(), Billing::default());
    subjects.models.insert("side/m".into(), Billing::default());
    subjects
        .tasks
        .insert("solo".into(), Some(vec!["flat/m".into()]));
    subjects
}

#[test]
fn the_current_answers_describe_the_settings_shown() {
    let subjects = plans();
    let mut draft = draft(FIXTURE);
    let level = |value: Value| {
        json!({"value": value, "options": [
            {"value": "save_quota", "top_score": 2093},
            {"value": "balanced", "top_score": 2185},
            {"value": "best", "top_score": 2300},
        ]})
    };
    // The pay-per-use plan `tolled` is no question here.
    assert_eq!(
        current(&draft, &subjects),
        json!({
            "plans": [
                {"id": "acme", "on": true, "locked": null},
                {"id": "zeta", "on": true, "locked": null},
            ],
            "level": level(json!("best")),
            "keep_free": {"value": null, "min": 0, "max": 80, "locked": null},
        })
    );
    for (score, value) in [
        (2185, json!("balanced")),
        (2093, json!("save_quota")),
        (2100, json!(null)),
        // Routing holds the scale at the strongest model.
        (2400, json!("best")),
    ] {
        let set = change(json!({"kind": "quality_scale", "top_score": score}));
        draft = draft.change(&subjects, &set).unwrap();
        assert_eq!(current(&draft, &subjects)["level"], level(value));
    }
    let same = change(json!({"kind": "keep_free", "plan": "zeta", "percent": 10}));
    let same = draft.change(&subjects, &same).unwrap();
    assert_eq!(current(&same, &subjects)["keep_free"]["value"], json!(10));
    for strongest in [None, Some(0.0), Some(f64::NAN)] {
        assert_eq!(View::new(&draft, &subjects).quick_setup(strongest), None);
    }
}

#[test]
fn a_plan_is_on_while_a_task_other_than_chats_uses_it() {
    let subjects = plans();
    for (text, on) in [
        (r#"{"providers": {"zeta": {"pin_only": true}}}"#, false),
        (r#"{"providers": {"zeta": {"only_for": ["head"]}}}"#, false),
        (
            r#"{"providers": {"zeta": {"pin_only": true, "automatic_for": ["solo"]}}}"#,
            true,
        ),
        (
            r#"{"providers": {"zeta": {"pin_only": true}}, "models": {"zeta/one": {"pin_only": false}}}"#,
            true,
        ),
        (
            r#"{"providers": {"zeta": {"pin_only": true}}, "consumers": {"solo": {"mode": "ladder", "ladder": ["zeta/one"]}}}"#,
            true,
        ),
        // The task doesn't follow this order.
        (
            r#"{"providers": {"zeta": {"pin_only": true}}, "consumers": {"solo": {"ladder": ["zeta/one"]}}}"#,
            false,
        ),
        // Naming a fixed model is no automatic use.
        (
            r#"{"providers": {"zeta": {"pin_only": true}}, "consumers": {"solo": {"pin": {"model": "zeta/one"}}}}"#,
            false,
        ),
    ] {
        assert_eq!(is_on(&draft(text), &subjects, "zeta"), on, "{text}");
    }
}

/// Answer one question after the other with the value it already shows, as the
/// app does: each step sends all answers so far on the edits from before.
#[test]
fn walking_through_the_questions_leaves_the_edits_as_they_were() {
    let subjects = wide_world();
    let mut random = Random(0x9e37_79b9);
    let mut own_level = 0;
    for _ in 0..60 {
        let text = full_settings(&mut random).to_string();
        let saved = draft(&text);
        let mut starts = vec![saved.clone()];
        let target = Target::Model(MODELS[random.below(2)].into());
        for state in ["never", "named", "automatic"] {
            if let Ok(next) = saved.change(&subjects, &rule(&target, "work.b", state)) {
                starts.push(next);
            }
        }
        for start in starts {
            let mut sent = json!({});
            for question in ["plans", "level", "keep_free"] {
                let shown = &current(&answer(&start, &subjects, sent.clone()), &subjects)[question];
                sent[question] = match question {
                    "plans" => shown
                        .as_array()
                        .unwrap()
                        .iter()
                        .map(|row| (row["id"].as_str().unwrap().to_owned(), row["on"].clone()))
                        .collect::<Map<_, _>>()
                        .into(),
                    _ => shown["value"].clone(),
                };
                own_level += usize::from(question == "level" && sent[question].is_null());
                let next = answer(&start, &subjects, sent.clone());
                assert_eq!(edits(&next), edits(&start), "{sent}\n{text}");
            }
        }
    }
    assert!(own_level > 10, "{own_level}");
}

#[test]
fn a_plan_switched_off_runs_only_when_named_also_for_later_tasks() {
    let subjects = wide_world();
    let mut random = Random(0x0ff_0ff);
    let (mut switched, mut emptied, mut shortened, mut warned) = (0, 0, 0, 0);
    for _ in 0..250 {
        let text = full_settings(&mut random).to_string();
        let saved = draft(&text);
        if !is_on(&saved, &subjects, "flat") {
            continue;
        }
        switched += 1;
        let next = answer(&saved, &subjects, json!({"plans": {"flat": false}}));
        let case = || format!("{}\n{text}", edits(&next));
        assert!(!is_on(&next, &subjects, "flat"), "{}", case());
        let before = delivered(Some(&text), None, &[]);
        let after = delivered(Some(&text), None, next.edits());
        let warnings = json!(next.changes(&subjects).warnings);
        for task in TASKS.iter().chain([&"registered.later"]) {
            let targets = MODELS
                .iter()
                .map(|model| Target::Model(model.to_string()))
                .chain(["flat", "side", "toll"].map(|plan| Target::Plan(plan.into())));
            for target in targets {
                let read = |config| selected(config, &subjects, &target, task);
                let expected = match read(&before) {
                    CellState::Automatic if target.key().starts_with("flat") => CellState::Named,
                    state => state,
                };
                assert_eq!(read(&after), expected, "{target:?} {task} {}", case());
            }

            let declared = subjects.tasks.get(*task).cloned().flatten();
            let was = followed(&before, task, declared.clone());
            let now = followed(&after, task, declared.clone());
            let rest = was.clone().map(|(own, order)| {
                let rest: Vec<String> = order
                    .into_iter()
                    .filter(|entry| !own || !entry.starts_with("flat/"))
                    .collect();
                (own, rest)
            });
            match (&was, &rest) {
                (Some((true, order)), Some((_, rest))) if rest.is_empty() && !order.is_empty() => {
                    emptied += 1;
                    assert_eq!(now, None, "{task} {}", case());
                }
                _ => {
                    shortened += usize::from(was != rest);
                    assert_eq!(now, rest, "{task} {}", case());
                }
            }
            if was != rest {
                warned += 1;
                assert!(
                    warnings
                        .as_array()
                        .unwrap()
                        .contains(&json!({"code": "order_changed", "task": task})),
                    "{task} {warnings} {}",
                    case()
                );
            }
        }
    }
    assert!(
        switched > 150 && emptied > 60 && shortened > 60 && warned > 120,
        "{switched} {emptied} {shortened} {warned}"
    );
}

/// Undoing a switch by hand ends where it began, also when the switch dropped
/// rules for single tasks and models of an order.
#[test]
fn a_plan_switched_off_and_on_again_gives_the_saved_settings() {
    let subjects = wide_world();
    let mut random = Random(0x0b0e_1105);
    let mut undone = 0;
    for _ in 0..120 {
        let text = full_settings(&mut random).to_string();
        let saved = draft(&text);
        let on = |plan| is_on(&saved, &subjects, plan);
        let switch = |draft: &Draft, plan: &str, on: bool| {
            answer(draft, &subjects, json!({"plans": {plan: on}}))
        };
        if on("flat") {
            undone += 1;
            let off = switch(&saved, "flat", false);
            assert_ne!(edits(&off), json!({}), "{text}");
            let back = switch(&off, "flat", true);
            assert_eq!(edits(&back), json!({}), "{}\n{text}", edits(&off));
            assert_eq!(json!(back.changes(&subjects).warnings), json!([]));
        }
        if on("flat") && on("side") {
            let both = switch(&switch(&saved, "flat", false), "side", false);
            let other = switch(&switch(&saved, "side", false), "flat", false);
            assert_eq!(edits(&both), edits(&other), "{text}");
            let once = json!({"plans": {"flat": false, "side": false}});
            assert_eq!(
                edits(&both),
                edits(&answer(&saved, &subjects, once)),
                "{text}"
            );
            for (first, second) in [("flat", "side"), ("side", "flat")] {
                let one = switch(&both, first, true);
                let alone = switch(&saved, second, false);
                assert_eq!(edits(&one), edits(&alone), "{first}\n{text}");
                assert_eq!(edits(&switch(&one, second, true)), json!({}), "{text}");
            }
        }
    }
    assert!(undone > 70, "{undone}");
}

const OWN: &str = r#"{
    "providers": {
        "acme": {"automatic_for": ["solo"], "not_for": ["tools.map"], "keep_free_percent": 10},
        "zeta": {"pin_only": true, "not_for": ["solo"], "pin_only_for": ["tools"]},
    },
    "models": {
        "acme/large": {"pin_only": false, "not_for": ["tools.map", "tasks.build"]},
        "zeta/one": {"not_for": ["tasks.build"]},
    },
    "consumers": {
        "tasks": {"mode": "ladder", "ladder": ["acme/small"]},
        "tasks.review": {"mode": "ladder", "ladder": ["acme/large:high", "zeta/one"]},
        "tools.map": {"mode": "ladder", "ladder": ["zeta/one"]},
        "solo": {"ladder": ["acme/small"]},
    },
}"#;

#[test]
fn switching_a_plan_off_writes_exactly_the_agreed_edits() {
    let subjects = plans();
    let off = answer(
        &draft(OWN),
        &subjects,
        json!({"plans": {"acme": false, "zeta": true}}),
    );
    assert_eq!(
        edits(&off),
        json!({
            "/providers/acme/automatic_for": null,
            "/providers/acme/pin_only": true,
            "/models/acme~1large/pin_only": null,
            "/consumers/tasks": null,
            "/consumers/tasks.review/ladder": ["zeta/one"],
            "/consumers/solo": null,
            // Its module declares an order, which would apply now.
            "/consumers/tasks.declared/mode": "demand",
        })
    );
    let changed = [
        "solo",
        "tasks",
        "tasks.build",
        "tasks.declared",
        "tasks.fixed",
        "tasks.review",
    ]
    .map(|task| json!({"code": "order_changed", "task": task}));
    assert_eq!(json!(off.changes(&subjects).warnings), json!(changed));

    // A change after the switch belongs to the person, so it stays. Everything
    // the switch did is still taken back.
    let never = change(
        json!({"kind": "rule", "target": "acme/large", "task": "tools.scan", "state": "never"}),
    );
    let later = off.change(&subjects, &never).unwrap();
    let back = answer(&later, &subjects, json!({"plans": {"acme": true}}));
    assert_eq!(
        edits(&back),
        json!({"/models/acme~1large/not_for": ["tools.map", "tasks.build", "tools.scan"]})
    );

    // An order chosen in between stays, with everything else taken back.
    let order = change(json!({"kind": "task_order", "task": "solo", "order": ["zeta/one"]}));
    let later = off.change(&subjects, &order).unwrap();
    let back = answer(&later, &subjects, json!({"plans": {"acme": true}}));
    assert_eq!(
        edits(&back),
        json!({
            "/consumers/solo/ladder": ["zeta/one"],
            "/consumers/solo/mode": "ladder",
        })
    );

    // A rule that uses the plan for one task switches it on again.
    let rule = change(
        json!({"kind": "rule", "target": {"plan": "acme"}, "task": "solo", "state": "automatic"}),
    );
    let partly = off.change(&subjects, &rule).unwrap();
    assert!(is_on(&partly, &subjects, "acme"));
    let off_again = answer(&partly, &subjects, json!({"plans": {"acme": false}}));
    assert_eq!(edits(&off_again), edits(&off));
}

/// The saved settings have this plan off, with rules of its own.
#[test]
fn a_plan_switched_on_loses_its_own_rules_and_keeps_those_of_its_models() {
    let subjects = plans();
    let text = r#"{
        "providers": {"zeta": {"pin_only": true, "not_for": ["solo"], "pin_only_for": ["tools"], "keep_free_percent": 5}},
        "models": {"zeta/one": {"not_for": ["solo", "tasks.build"]}}
    }"#;
    let saved = draft(text);
    let on = answer(&saved, &subjects, json!({"plans": {"zeta": true}}));
    assert_eq!(
        edits(&on),
        json!({
            "/providers/zeta/pin_only": null,
            "/providers/zeta/not_for": null,
            "/providers/zeta/pin_only_for": null,
            // The model's list had to repeat the plan's name.
            "/models/zeta~1one/not_for": ["tasks.build"],
        })
    );
    let config = delivered(Some(text), None, on.edits());
    let read = |task| selected(&config, &subjects, &Target::Model("zeta/one".into()), task);
    assert_eq!(read("tasks.build"), CellState::Never);
    for task in ["solo", "tools.scan", "registered.later"] {
        assert_eq!(read(task), CellState::Automatic, "{task}");
    }
    let off = answer(&on, &subjects, json!({"plans": {"zeta": false}}));
    assert_eq!(edits(&off), json!({}));

    // The rules on its only model keep this plan off.
    let kept = r#"{"providers": {"zeta": {"pin_only": true}}, "models": {"zeta/one": {"pin_only": true}}}"#;
    let refused = try_answer(&draft(kept), &subjects, json!({"plans": {"zeta": true}}));
    assert_eq!(reason(refused), ChangeProblem::CannotApply);
}

#[test]
fn best_follows_the_strongest_model_and_the_other_levels_are_numbers() {
    let subjects = plans();
    let level = |draft: &Draft, level: &str| answer(draft, &subjects, json!({"level": level}));
    let saved = draft(FIXTURE);
    for (value, score) in [("balanced", 2185), ("save_quota", 2093)] {
        let next = level(&saved, value);
        assert_eq!(edits(&next), json!({"/quality_at_100": score}));
        assert_eq!(current(&next, &subjects)["level"]["value"], value);
        let config = delivered(Some(FIXTURE), None, next.edits());
        let scale = config.apply(&mut Vec::new()).routing_config.quality_at_100;
        assert_eq!(scale, Some(f64::from(score)));
    }
    let own = draft(r#"{"quality_at_100": 2185}"#);
    let best = level(&own, "best");
    assert_eq!(edits(&best), json!({"/quality_at_100": null}));
    let with_a_stronger_model = |draft: &Draft| {
        let answers = View::new(draft, &subjects).quick_setup(Some(STRONGEST + 200.0));
        json!(answers.unwrap().level.value)
    };
    assert_eq!(with_a_stronger_model(&best), "best");
    assert_eq!(with_a_stronger_model(&own), json!(null));
    assert_eq!(edits(&level(&own, "balanced")), json!({}));

    // Without an own number, a lower one set for all computers would apply.
    let fleet = json!({"quality_at_100": 2000});
    let user = r#"{"quality_at_100": 2185}"#;
    let own = Draft::unedited(&saved_layers(Some(user), Some(&fleet)));
    let best = level(&own, "best");
    assert_eq!(edits(&best), json!({"/quality_at_100": 2300}));
    assert_eq!(current(&best, &subjects)["level"]["value"], "best");
    // The scale follows the strongest model already.
    assert_eq!(edits(&level(&saved, "best")), json!({}));

    let balanced = Change::parse(json!({"kind": "quick_setup", "level": "balanced"})).unwrap();
    assert_eq!(
        reason(saved.change(&subjects, &balanced)),
        ChangeProblem::CannotApply,
        "no score is known here"
    );
}

#[test]
fn a_reserve_reaches_every_plan_that_is_on_after_the_change() {
    let subjects = plans();
    let saved = draft(FIXTURE);
    let next = answer(&saved, &subjects, json!({"keep_free": 20}));
    let both = json!({
        "/providers/acme/keep_free_percent": 20,
        "/providers/zeta/keep_free_percent": 20,
    });
    assert_eq!(edits(&next), both);
    let config = delivered(Some(FIXTURE), None, next.edits());
    let kept = ["acme", "zeta", "tolled"].map(|plan| config.pricing().keep_free_percent(plan));
    assert_eq!(kept, [20.0, 20.0, 0.0]);

    let one = answer(
        &saved,
        &subjects,
        json!({"plans": {"zeta": false}, "keep_free": 20}),
    );
    assert_eq!(
        edits(&one),
        json!({"/providers/acme/keep_free_percent": 20, "/providers/zeta/pin_only": true})
    );
    // This plan alone keeps what is asked for, so nothing changes for it.
    let one = answer(
        &saved,
        &subjects,
        json!({"plans": {"zeta": false}, "keep_free": 10}),
    );
    assert_eq!(edits(&one), json!({"/providers/zeta/pin_only": true}));

    // More than the assistant offers, but the plans have it already.
    let high =
        r#"{"providers": {"acme": {"keep_free_percent": 90}, "zeta": {"keep_free_percent": 90}}}"#;
    let high = draft(high);
    assert_eq!(
        edits(&answer(&high, &subjects, json!({"keep_free": 90}))),
        json!({})
    );
    for percent in [json!(81), json!(-1)] {
        assert_eq!(
            reason(try_answer(&high, &subjects, json!({"keep_free": percent}))),
            ChangeProblem::UnknownValue
        );
    }
}

/// With a share kept free, a plan that nobody can read does no background work.
#[test]
fn a_plan_whose_quota_was_never_read_keeps_nothing_free() {
    let mut subjects = plans();
    subjects.unread.insert("zeta".into());
    let warning =
        json!([{"code": "keep_free_left_out", "plan": "zeta", "reason": "no_quota_reading"}]);
    let warnings = |draft: &Draft| json!(draft.changes(&subjects).warnings);
    let answered =
        |text: &str, percent: u8| answer(&draft(text), &subjects, json!({"keep_free": percent}));

    let next = answered(FIXTURE, 20);
    assert_eq!(
        edits(&next),
        json!({"/providers/acme/keep_free_percent": 20})
    );
    assert_eq!(warnings(&next), warning);
    // The page shows the answer that the other plan has now, and giving it
    // again changes nothing.
    assert_eq!(current(&next, &subjects)["keep_free"]["value"], 20);
    assert_eq!(
        edits(&answer(&next, &subjects, json!({"keep_free": 20}))),
        edits(&next)
    );

    // A share from before the plan was known to have no reading goes.
    let kept = r#"{"providers": {"zeta": {"keep_free_percent": 30}}}"#;
    let next = answered(kept, 20);
    let config = delivered(Some(kept), None, next.edits());
    let shares = ["acme", "zeta"].map(|plan| config.pricing().keep_free_percent(plan));
    assert_eq!(shares, [20.0, 0.0]);
    assert_eq!(warnings(&next), warning);

    // Nothing is left out when nothing should be kept.
    let next = answered(FIXTURE, 0);
    assert_eq!(warnings(&next), json!([]));

    // With no other plan on, nothing changes, and the warning still comes.
    let alone = r#"{"providers": {"acme": {"pin_only": true}}}"#;
    let next = answered(alone, 20);
    assert_eq!(edits(&next), json!({}));
    assert!(next.has_changes());
    assert_eq!(warnings(&next), warning);
    assert_eq!(current(&next, &subjects)["keep_free"]["value"], 0);
}

/// Rules on single models and reserves that differ, some saved and some from
/// this draft, outlive answers about something else.
#[test]
fn own_rules_and_reserves_survive_answers_that_do_not_touch_them() {
    let subjects = plans();
    let mut start = draft(FIXTURE);
    for value in [
        json!({"kind": "rule", "target": "acme/small", "task": "solo", "state": "never"}),
        json!({"kind": "keep_free", "plan": "zeta", "percent": 35}),
        json!({"kind": "task_order", "task": "solo", "order": ["acme/small"]}),
    ] {
        start = start.change(&subjects, &change(value)).unwrap();
    }
    let answers = json!({"plans": {"acme": true, "zeta": true}, "level": "balanced"});
    let next = answer(&start, &subjects, answers);
    let mut expected = edits(&start);
    expected["/quality_at_100"] = json!(2185);
    assert_eq!(edits(&next), expected);
}

#[test]
fn plans_the_page_can_not_switch_are_refused() {
    let subjects = plans();
    let refused = |draft: &Draft, plan: &str, on| {
        reason(try_answer(draft, &subjects, json!({"plans": {plan: on}})))
    };
    let saved = draft(FIXTURE);
    for on in [true, false] {
        assert_eq!(refused(&saved, "tolled", on), ChangeProblem::UnknownValue);
        assert_eq!(refused(&saved, "nobody", on), ChangeProblem::UnknownPlan);
    }

    let locked = json!("set_for_all_computers");
    let providers = json!({"providers": {"zeta": {"pin_only": true}}});
    let draft = Draft::unedited(&saved_layers(Some("{}"), Some(&providers)));
    let answers = current(&draft, &subjects);
    assert_eq!(answers["plans"][0]["locked"], locked);
    assert_eq!(answers["plans"][1]["locked"], locked);
    assert_eq!(answers["keep_free"]["locked"], locked);
    for (plan, now) in [("acme", true), ("zeta", false)] {
        assert_eq!(
            refused(&draft, plan, !now),
            ChangeProblem::SetForAllComputers
        );
        let same = answer(&draft, &subjects, json!({"plans": {plan: now}}));
        assert_eq!(edits(&same), json!({}));
    }
    assert_eq!(
        reason(try_answer(&draft, &subjects, json!({"keep_free": 20}))),
        ChangeProblem::SetForAllComputers
    );

    // Switching this plan off needs an edit to a map set for all computers.
    for fleet in [
        json!({"models": {"zeta/one": {"automatic_for": ["solo"]}}}),
        json!({"consumers": {"solo": {"mode": "ladder", "ladder": ["zeta/one"]}}}),
    ] {
        let draft = Draft::unedited(&saved_layers(Some("{}"), Some(&fleet)));
        let answers = current(&draft, &subjects);
        assert_eq!(answers["plans"][0]["locked"], json!(null), "{fleet}");
        assert_eq!(answers["plans"][1]["locked"], locked, "{fleet}");
        assert_eq!(
            refused(&draft, "zeta", false),
            ChangeProblem::SetForAllComputers,
            "{fleet}"
        );
    }

    for value in [
        json!({"plans": {"acme": "yes"}}),
        json!({"plans": ["acme"]}),
        json!({"level": 3}),
        json!({"reserve": 20}),
    ] {
        assert_eq!(
            reason(try_answer(&saved, &subjects, value.clone())),
            ChangeProblem::Malformed,
            "{value}"
        );
    }
    assert_eq!(
        reason(try_answer(&saved, &subjects, json!({"level": "cheapest"}))),
        ChangeProblem::UnknownValue
    );
}

/// The warning is about a plan switched off, not about any edit of an order.
#[test]
fn an_order_changed_by_hand_gives_no_warning() {
    let subjects = plans();
    let order =
        change(json!({"kind": "task_order", "task": "tasks.review", "order": ["zeta/one"]}));
    let next = draft(FIXTURE).change(&subjects, &order).unwrap();
    assert_eq!(json!(next.changes(&subjects).warnings), json!([]));
    let off = answer(&next, &subjects, json!({"plans": {"zeta": false}}));
    // The saved order has only models of the other plan, which is still on.
    assert_eq!(json!(off.changes(&subjects).warnings), json!([]));
}

/// An API key whose usage a subscription includes: routing picks it by itself,
/// so it is a plan like any other. A mark in the settings can say otherwise.
#[test]
fn a_key_that_a_subscription_includes_is_a_plan() {
    let mut subjects = plans();
    let included = Billing {
        key_plan_covered: true,
        ..paid()
    };
    subjects.plans.insert("bundle".into(), included.clone());
    subjects.models.insert("bundle/one".into(), included);
    let model = Target::Model("bundle/one".into());

    let saved = draft(FIXTURE);
    assert_eq!(
        current(&saved, &subjects)["plans"][1],
        json!({"id": "bundle", "on": true, "locked": null})
    );
    assert_eq!(View::new(&saved, &subjects).paid_automatic("bundle"), None);
    let off = answer(&saved, &subjects, json!({"plans": {"bundle": false}}));
    assert_eq!(edits(&off), json!({"/providers/bundle/pin_only": true}));
    assert!(!is_on(&off, &subjects, "bundle"));
    let config = delivered(Some(FIXTURE), None, off.edits());
    for task in ["solo", "registered.later"] {
        assert_eq!(
            selected(&config, &subjects, &model, task),
            CellState::Named,
            "{task}"
        );
    }
    let on = answer(&off, &subjects, json!({"plans": {"bundle": true}}));
    assert_eq!(edits(&on), json!({}));

    let marked = draft(r#"{"providers": {"bundle": {"subscription": false}}}"#);
    let shown = current(&marked, &subjects);
    let listed = shown["plans"].as_array().unwrap();
    assert!(listed.iter().all(|row| row["id"] != "bundle"), "{shown}");
    let paid = View::new(&marked, &subjects).paid_automatic("bundle");
    assert!(!paid.unwrap().value);
    for on in [true, false] {
        let answers = json!({"plans": {"bundle": on}});
        assert_eq!(
            reason(try_answer(&marked, &subjects, answers)),
            ChangeProblem::UnknownValue
        );
    }
}
