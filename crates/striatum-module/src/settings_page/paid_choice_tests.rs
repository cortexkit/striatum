//! When the question about a paid key is open, and what its two answers save.

use serde_json::{json, Value};
use striatum_core::billing::RouteBilling;

use super::test_support_tests::*;
use super::*;

/// `mint` and `brass` are keys with a price per use, `sun` is a subscription
/// and `clay` is a key whose models cost nothing.
const PLANS: [(&str, RouteBilling); 4] = [
    ("brass", RouteBilling::PayPerToken),
    ("clay", RouteBilling::Free),
    ("mint", RouteBilling::PayPerToken),
    ("sun", RouteBilling::Subscription),
];
const TASKS: [&str; 4] = ["head", "broca.classifier", "work.build", "work.review"];

fn computer(plans: &[&str]) -> Subjects {
    let mut subjects = Subjects {
        tasks: TASKS.iter().map(|task| (task.to_string(), None)).collect(),
        ..Default::default()
    };
    for (plan, class) in PLANS.iter().filter(|(plan, _)| plans.contains(plan)) {
        let billing = if *class == RouteBilling::Subscription {
            Billing::default()
        } else {
            paid()
        };
        for model in ["one", "two"] {
            subjects
                .models
                .insert(format!("{plan}/{model}"), billing.clone());
        }
        subjects.plans.insert(
            plan.to_string(),
            Billing {
                plan_class: Some(*class),
                ..billing
            },
        );
    }
    subjects
}

/// The question when every known model runs here, and those of `spark` need no
/// login.
fn asked(draft: &Draft, subjects: &Subjects) -> Value {
    let models: Vec<Pickable<'_>> = subjects
        .models
        .keys()
        .map(|id| Pickable {
            id,
            keyless: id.starts_with("spark/"),
        })
        .collect();
    json!(View::new(draft, subjects).paid_choice(TASKS.into_iter(), &models))
}

fn question(plans: &[&str], jobs_refused: bool) -> Value {
    let plans: Vec<Value> = plans
        .iter()
        .map(|plan| json!({"id": plan, "locked": null}))
        .collect();
    json!({"plans": plans, "jobs_refused": jobs_refused})
}

fn answer(plan: &str, on: bool) -> Change {
    change(json!({"kind": "paid_choice", "plan": plan, "on": on}))
}

fn answered(draft: &Draft, subjects: &Subjects, plan: &str, on: bool) -> Draft {
    draft
        .change(subjects, &answer(plan, on))
        .unwrap_or_else(|error| panic!("{plan} {on}: {error:?}"))
}

#[test]
fn a_paid_key_is_asked_about_until_a_rule_decides() {
    let subjects = computer(&["mint"]);
    let open = question(&["mint"], true);
    for (text, expected) in [
        ("{}", open.clone()),
        // Settings that say nothing about automatic use.
        (
            r#"{"providers": {"mint": {"keep_free_percent": 5}}}"#,
            open.clone(),
        ),
        (
            r#"{"providers": {"mint": {"not_for": ["work.review"]}}}"#,
            open.clone(),
        ),
        (
            r#"{"models": {"mint/one": {"pin_only_for": ["work"]}}}"#,
            open.clone(),
        ),
        // Another plan's rule, also for a plan with a similar name.
        (r#"{"providers": {"mint-two": {"pin_only": true}}}"#, open),
        // Decided for the plan.
        (
            r#"{"providers": {"mint": {"pin_only": true}}}"#,
            json!(null),
        ),
        (
            r#"{"providers": {"mint": {"pin_only": false}}}"#,
            json!(null),
        ),
        (
            r#"{"providers": {"mint": {"automatic_for": ["work.build"]}}}"#,
            json!(null),
        ),
        (
            r#"{"providers": {"mint": {"automatic_for": []}}}"#,
            json!(null),
        ),
        // Decided for one model.
        (
            r#"{"models": {"mint/one": {"pin_only": true}}}"#,
            json!(null),
        ),
        (
            r#"{"models": {"mint/one": {"automatic_for": ["work.build"]}}}"#,
            json!(null),
        ),
        // A "yes" would let no task use it.
        (
            r#"{"providers": {"mint": {"not_for": ["work"]}}}"#,
            json!(null),
        ),
        (
            r#"{"providers": {"mint": {"only_for": ["head", "broca"]}}}"#,
            json!(null),
        ),
    ] {
        assert_eq!(asked(&draft(text), &subjects), expected, "{text}");
    }
}

#[test]
fn a_decision_for_all_computers_counts_and_other_values_there_lock_the_question() {
    let subjects = computer(&["mint"]);
    let with = |fleet: Value| Draft::unedited(&saved_layers(Some("{}"), Some(&fleet)));
    for map in [
        json!({"providers": {"mint": {"pin_only": true}}}),
        json!({"providers": {"mint": {"automatic_for": []}}}),
        json!({"models": {"mint/one": {"pin_only": false}}}),
    ] {
        assert_eq!(asked(&with(map.clone()), &subjects), json!(null), "{map}");
    }
    let other = with(json!({"providers": {"mint": {"keep_free_percent": 5}}}));
    assert_eq!(
        asked(&other, &subjects),
        json!({"plans": [{"id": "mint", "locked": "set_for_all_computers"}], "jobs_refused": true})
    );
    for on in [true, false] {
        assert_eq!(
            reason(other.change(&subjects, &answer("mint", on))),
            ChangeProblem::SetForAllComputers
        );
    }
}

#[test]
fn a_subscription_that_may_take_a_job_leaves_nothing_to_ask() {
    let subjects = computer(&["mint", "sun"]);
    let open = question(&["mint"], true);
    for (text, expected) in [
        ("{}", json!(null)),
        (
            r#"{"providers": {"sun": {"not_for": ["work.build"]}}}"#,
            json!(null),
        ),
        // Switched off, but an order still uses it.
        (
            r#"{"providers": {"sun": {"pin_only": true}},
                "consumers": {"work.build": {"mode": "ladder", "ladder": ["sun/one:high"]}}}"#,
            json!(null),
        ),
        (
            r#"{"providers": {"sun": {"pin_only": true}}}"#,
            open.clone(),
        ),
        (
            r#"{"providers": {"sun": {"not_for": ["work"]}}}"#,
            open.clone(),
        ),
        // Chats and decisions are no jobs in this question.
        (
            r#"{"providers": {"sun": {"only_for": ["head", "broca.classifier"]}}}"#,
            open,
        ),
    ] {
        assert_eq!(asked(&draft(text), &subjects), expected, "{text}");
    }
}

#[test]
fn jobs_are_refused_only_while_nothing_else_may_take_one() {
    let two = computer(&["brass", "mint"]);
    let draft = draft("{}");
    assert_eq!(asked(&draft, &two), question(&["brass", "mint"], true));
    let yes = answered(&draft, &two, "mint", true);
    assert_eq!(asked(&yes, &two), question(&["brass"], false));
    let no = answered(&draft, &two, "mint", false);
    assert_eq!(asked(&no, &two), question(&["brass"], true));
    let both = answered(&no, &two, "brass", false);
    assert_eq!(asked(&both, &two), json!(null));

    // A key without costs is held back like every key, and no question here.
    let free = computer(&["clay", "mint"]);
    assert_eq!(asked(&draft, &free), question(&["mint"], true));
    let allowed =
        super::test_support_tests::draft(r#"{"providers": {"clay": {"pin_only": false}}}"#);
    assert_eq!(asked(&allowed, &free), question(&["mint"], false));

    let mut keyless = computer(&["mint"]);
    keyless
        .models
        .insert("spark/free".into(), Billing::default());
    assert_eq!(asked(&draft, &keyless), question(&["mint"], false));
    let off = super::test_support_tests::draft(r#"{"providers": {"spark": {"pin_only": true}}}"#);
    assert_eq!(asked(&off, &keyless), question(&["mint"], true));
}

#[test]
fn a_key_without_a_model_for_tasks_is_no_question() {
    let subjects = computer(&["mint", "brass"]);
    let one = [Pickable {
        id: "mint/one",
        keyless: false,
    }];
    let draft = draft("{}");
    let view = View::new(&draft, &subjects);
    let ask = |tasks: &[&'static str], models: &[Pickable<'_>]| {
        json!(view.paid_choice(tasks.iter().copied(), models))
    };
    assert_eq!(ask(&TASKS, &one), question(&["mint"], true));
    assert_eq!(ask(&TASKS, &[]), json!(null));
    assert_eq!(ask(&["head", "broca.classifier"], &one), json!(null));
}

/// The rules of one plan in the settings the daemon would deliver.
fn rules(text: &str, draft: &Draft, plan: &str) -> (Option<bool>, Option<Vec<String>>) {
    let config = delivered(Some(text), None, draft.edits());
    let rules = config.rules_at(plan).cloned().unwrap_or_default();
    (rules.pin_only, rules.automatic_for)
}

#[test]
fn yes_gives_the_edits_of_the_switch_and_no_saves_an_empty_list() {
    let subjects = computer(&["mint"]);
    let switch = change(json!({"kind": "paid_automatic", "plan": "mint", "on": true}));
    for (text, declined) in [
        ("{}", None),
        (r#"{"providers": {"mint": {"pin_only": false}}}"#, None),
        (r#"{"providers": {"mint": {"pin_only": true}}}"#, Some(true)),
        (
            r#"{"providers": {"mint": {"automatic_for": ["work.build"]}}}"#,
            None,
        ),
        (r#"{"providers": {"mint": {"automatic_for": []}}}"#, None),
    ] {
        let saved = draft(text);
        let yes = answered(&saved, &subjects, "mint", true);
        let switched = saved.change(&subjects, &switch).unwrap();
        assert_eq!(edits(&yes), edits(&switched), "{text}");
        assert_eq!(rules(text, &yes, "mint").0, Some(false), "{text}");

        let no = answered(&saved, &subjects, "mint", false);
        assert_eq!(rules(text, &no, "mint"), (declined, Some(vec![])), "{text}");
        // The other button in the same draft, and the same one again.
        let changed = answered(&yes, &subjects, "mint", false);
        assert_eq!(edits(&changed), edits(&no), "{text}");
        let again = answered(&no, &subjects, "mint", false);
        assert_eq!(edits(&again), edits(&no), "{text}");
        let back = answered(&no, &subjects, "mint", true);
        assert_eq!(rules(text, &back, "mint").0, Some(false), "{text}");
        for task in ["work.build", "work.review", "broca.classifier"] {
            let target = Target::Plan("mint".into());
            let state = |draft: &Draft| {
                let config = delivered(Some(text), None, draft.edits());
                selected(&config, &subjects, &target, task)
            };
            assert_eq!(state(&no), CellState::Named, "{task} {text}");
            assert_eq!(state(&back), CellState::Automatic, "{task} {text}");
        }
    }
}

#[test]
fn no_stops_neither_free_models_of_the_provider_nor_a_model_with_its_own_rule() {
    let mut subjects = computer(&["mint"]);
    subjects
        .models
        .insert("mint/free".into(), Billing::default());
    let text = r#"{"models": {"mint/two": {"automatic_for": ["work.build"]}}}"#;
    let saved = draft(text);
    let no = answered(&saved, &subjects, "mint", false);
    let config = delivered(Some(text), None, no.edits());
    for (model, task, expected) in [
        ("mint/free", "work.build", CellState::Automatic),
        ("mint/free", "work.review", CellState::Automatic),
        ("mint/one", "work.build", CellState::Named),
        ("mint/two", "work.build", CellState::Automatic),
        ("mint/two", "work.review", CellState::Named),
    ] {
        let target = Target::Model(model.into());
        assert_eq!(
            selected(saved.config(), &subjects, &target, task),
            expected,
            "{model} {task} before"
        );
        assert_eq!(
            selected(&config, &subjects, &target, task),
            expected,
            "{model} {task}"
        );
    }
    assert_eq!(json!(no.changes(&subjects).rules), json!([]));
}

#[test]
fn an_answer_is_refused_where_there_is_no_price_per_use() {
    let subjects = computer(&["mint", "sun", "clay"]);
    let draft = draft("{}");
    for on in [true, false] {
        for (plan, problem) in [
            ("sun", ChangeProblem::NotPaid),
            ("clay", ChangeProblem::NotPaid),
            ("nobody", ChangeProblem::UnknownPlan),
        ] {
            let refused = draft.change(&subjects, &answer(plan, on));
            assert_eq!(reason(refused), problem, "{plan} {on}");
        }
    }
    let missing = Change::parse(json!({"kind": "paid_choice", "plan": "mint"}));
    assert!(matches!(
        missing,
        Err(Refusal::InvalidChange {
            reason: ChangeProblem::Malformed,
            ..
        })
    ));
}

#[test]
fn the_effects_name_a_no_only_where_the_switch_does_not() {
    let subjects = computer(&["mint"]);
    let named = |text: &str, change: &Change| {
        let next = draft(text).change(&subjects, change).unwrap();
        json!(next.changes(&subjects).settings)
    };
    let (yes, no) = (answer("mint", true), answer("mint", false));
    let switched = |before: bool| json!([{"kind": "paid_automatic", "plan": "mint", "before": before, "after": !before}]);
    let declined = json!([{"kind": "paid_choice", "plan": "mint", "before": null, "after": false}]);
    assert_eq!(named("{}", &yes), switched(false));
    assert_eq!(named("{}", &no), declined);
    let allowed = r#"{"providers": {"mint": {"pin_only": false}}}"#;
    assert_eq!(named(allowed, &no), switched(true));
    let some = r#"{"providers": {"mint": {"automatic_for": ["work.build"]}}}"#;
    assert_eq!(named(some, &no), declined);
    let answered = r#"{"providers": {"mint": {"automatic_for": []}}}"#;
    assert_eq!(named(answered, &no), json!([]));
    assert_eq!(named(answered, &yes), switched(false));
    // Taking the answer back opens the question again.
    let reset = change(json!({"kind": "reset", "plan": "mint"}));
    assert_eq!(
        named(answered, &reset),
        json!([{"kind": "paid_choice", "plan": "mint", "before": false, "after": null}])
    );
    assert_eq!(
        asked(
            &draft(answered).change(&subjects, &reset).unwrap(),
            &subjects
        ),
        question(&["mint"], true)
    );
}

#[test]
fn other_clicks_keep_a_no() {
    let subjects = computer(&["mint"]);
    let rule = |target: Value, state: &str| {
        change(json!({"kind": "rule", "target": target, "task": "work.build", "state": state}))
    };
    let plan = json!({"plan": "mint"});
    let clicks = [
        rule(plan.clone(), "never"),
        rule(plan.clone(), "named"),
        rule(json!("mint/one"), "never"),
        rule(json!("mint/one"), "inherit"),
        change(json!({"kind": "keep_free", "plan": "mint", "percent": 20})),
        change(json!({"kind": "reset", "model": "mint/one"})),
        change(json!({"kind": "reset", "task": "work.build"})),
    ];
    for text in ["{}", r#"{"providers": {"mint": {"automatic_for": []}}}"#] {
        let mut draft = answered(&draft(text), &subjects, "mint", false);
        for click in &clicks {
            draft = draft.change(&subjects, click).unwrap();
            assert_eq!(
                rules(text, &draft, "mint").1,
                Some(vec![]),
                "{click:?} {text}"
            );
            assert_eq!(asked(&draft, &subjects), json!(null), "{click:?} {text}");
        }
        // This one sets the very list that holds the answer.
        let opened = draft
            .change(&subjects, &rule(plan.clone(), "automatic"))
            .unwrap();
        assert_eq!(
            rules(text, &opened, "mint").1,
            Some(vec!["work.build".to_owned()]),
            "{text}"
        );
    }
}
