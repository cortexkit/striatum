//! One test per kind of change, against a file with the shape of a real one.

use serde_json::{json, Value};

use super::test_support_tests::*;
use super::*;
use crate::config_policy::BelowBarPolicy;
use crate::tier_settings::Tier;
use striatum_core::accounts::AccountStrategy;

/// Apply changes in order, and check the edits as the daemon would.
fn after(text: &str, changes: &[Value]) -> Draft {
    let mut next = draft(text);
    for value in changes {
        next = next
            .change(&subjects(), &change(value.clone()))
            .unwrap_or_else(|error| panic!("{value}: {error:?}"));
    }
    delivered(Some(text), None, next.edits());
    next
}

fn refused(text: &str, value: Value) -> ChangeProblem {
    reason(draft(text).change(&subjects(), &change(value)))
}

fn rule(target: Value, task: &str, state: &str) -> Value {
    json!({"kind": "rule", "target": target, "task": task, "state": state})
}

fn cell(draft: &Draft, target: Target, task: &str) -> Value {
    json!(View::new(draft, &subjects()).cell(&target, task))
}

fn model(id: &str) -> Target {
    Target::Model(id.into())
}

fn plan(id: &str) -> Target {
    Target::Plan(id.into())
}

#[test]
fn the_quality_scale_is_set_removed_and_checked() {
    let set = json!({"kind": "quality_scale", "top_score": 2189});
    let clear = json!({"kind": "quality_scale", "top_score": null});
    let next = after(FIXTURE, &[set.clone()]);
    assert_eq!(edits(&next), json!({"/quality_at_100": 2189}));
    let subjects = subjects();
    let scale = View::new(&next, &subjects).quality_scale();
    assert_eq!((scale.value, scale.source), (Some(2189.0), Source::Own));
    assert_eq!(edits(&after(FIXTURE, &[set, clear.clone()])), json!({}));
    let own = r#"{"quality_at_100": 2000}"#;
    assert_eq!(
        edits(&after(own, &[clear])),
        json!({"/quality_at_100": null})
    );
    for score in [json!(0), json!(-3)] {
        assert_eq!(
            refused(
                FIXTURE,
                json!({"kind": "quality_scale", "top_score": score})
            ),
            ChangeProblem::UnknownValue
        );
    }
}

#[test]
fn a_first_rule_starts_from_the_plans_list_and_the_last_one_removes_the_entry() {
    let never = rule(json!("acme/small"), "solo", "never");
    let next = after(FIXTURE, &[never.clone()]);
    assert_eq!(
        edits(&next),
        json!({"/models/acme~1small/not_for": ["tools", "solo"]})
    );
    assert_eq!(
        cell(&next, model("acme/small"), "solo"),
        json!({"state": "never", "source": {"from": "own"}, "locked": null})
    );
    // The name the list had to repeat is still the plan's rule.
    assert_eq!(
        cell(&next, model("acme/small"), "tools.scan")["source"],
        json!({"from": "plan", "id": "acme"})
    );
    let inherit = rule(json!("acme/small"), "solo", "inherit");
    assert_eq!(edits(&after(FIXTURE, &[never, inherit.clone()])), json!({}));

    let own = r#"{"models": {"acme/small": {"not_for": ["solo"]}, "acme/large": {}}}"#;
    assert_eq!(
        edits(&after(own, &[inherit])),
        json!({"/models/acme~1small": null}),
        "an entry goes with its last field"
    );
    let empty = r#"{"models": {"acme/large": {}}}"#;
    let there_and_back = [
        rule(json!("acme/large"), "solo", "never"),
        rule(json!("acme/large"), "solo", "automatic"),
    ];
    assert_eq!(
        edits(&after(empty, &there_and_back)),
        json!({}),
        "an entry that was empty before stays"
    );
}

#[test]
fn the_path_of_a_model_with_slashes_and_a_tilde_is_escaped() {
    let next = after(
        FIXTURE,
        &[rule(json!("acme/vendor/de~ep"), "tasks.build", "named")],
    );
    assert_eq!(
        edits(&next),
        json!({"/models/acme~1vendor~1de~0ep/pin_only_for": ["tasks.build"]})
    );
}

#[test]
fn a_paid_plan_or_model_becomes_automatic_for_one_task_only() {
    for (target, wire, path) in [
        (
            model("tolled/two"),
            json!("tolled/two"),
            "/models/tolled~1two/automatic_for",
        ),
        (
            plan("tolled"),
            json!({"plan": "tolled"}),
            "/providers/tolled/automatic_for",
        ),
    ] {
        let next = after(FIXTURE, &[rule(wire.clone(), "solo", "automatic")]);
        assert_eq!(edits(&next), json!({ path: ["solo"] }));
        assert_eq!(cell(&next, target.clone(), "solo")["state"], "automatic");
        assert_eq!(
            cell(&next, target, "tools.map"),
            json!({"state": "named", "source": {"from": "built_in"}, "locked": null})
        );
        let back = after(
            FIXTURE,
            &[
                rule(wire.clone(), "solo", "automatic"),
                rule(wire, "solo", "named"),
            ],
        );
        assert_eq!(edits(&back), json!({}));
    }
}

#[test]
fn a_chat_only_lists_or_hides_a_model() {
    let never = rule(json!("acme/large"), "head", "never");
    let named = rule(json!("acme/large"), "head", "named");
    assert_eq!(
        refused(FIXTURE, rule(json!("acme/large"), "head", "automatic")),
        ChangeProblem::ChosenInChat
    );
    assert_eq!(
        cell(&draft(FIXTURE), model("acme/large"), "head")["state"],
        "named"
    );
    let hidden = after(FIXTURE, &[never.clone()]);
    assert_eq!(
        edits(&hidden),
        json!({"/models/acme~1large/not_for": ["tools", "head"]})
    );
    assert_eq!(edits(&after(FIXTURE, &[never, named.clone()])), json!({}));
    assert_eq!(edits(&after(FIXTURE, &[named])), json!({}));
}

#[test]
fn a_group_rule_is_split_into_its_known_tasks_with_a_warning_and_comes_back() {
    let on = rule(json!({"plan": "acme"}), "tools.scan", "automatic");
    let next = after(FIXTURE, &[on.clone()]);
    assert_eq!(
        edits(&next),
        json!({"/providers/acme/not_for": ["tools.map"]})
    );
    assert_eq!(
        json!(next.changes(&subjects()).warnings),
        json!([{"code": "rule_split", "target": {"plan": "acme"}, "task": "tools"}])
    );
    let off = rule(json!({"plan": "acme"}), "tools.scan", "never");
    let back = after(FIXTURE, &[on, off]);
    assert_eq!(edits(&back), json!({}));
    assert!(back.changes(&subjects()).warnings.is_empty());
}

/// `tools.scan` is a task of its own. No list can block it and leave out the
/// task below it, so the change would silently allow `tools.scan` as well.
#[test]
fn a_task_that_can_be_requested_keeps_its_own_state() {
    let blocked = r#"{"providers": {"acme": {"not_for": ["tools.scan"]}}}"#;
    assert_eq!(
        refused(
            blocked,
            rule(json!({"plan": "acme"}), "tools.scan.deep", "automatic")
        ),
        ChangeProblem::BroaderTask
    );
    // Asking for a name wins over choosing automatically, so here the broader
    // task can stay on its list.
    let lifted = r#"{"providers": {"acme": {"pin_only": true, "automatic_for": ["tools.scan"]}}}"#;
    let next = after(
        lifted,
        &[rule(json!({"plan": "acme"}), "tools.scan.deep", "named")],
    );
    assert_eq!(
        edits(&next),
        json!({"/providers/acme/pin_only_for": ["tools.scan.deep"]})
    );
    assert_eq!(
        cell(&next, plan("acme"), "tools.scan")["state"],
        "automatic"
    );
    let paid = r#"{"providers": {"tolled": {"automatic_for": ["tools.scan"]}}}"#;
    assert_eq!(
        cell(&draft(paid), plan("tolled"), "tools.scan.deep")["source"],
        json!({"from": "task", "id": "tools.scan"})
    );
}

#[test]
fn a_model_outside_the_plans_own_list_can_not_be_allowed() {
    let listed = r#"{"providers": {"acme": {"models": ["large"]}}}"#;
    assert_eq!(
        refused(listed, rule(json!("acme/small"), "solo", "named")),
        ChangeProblem::NotInPlan
    );
    assert_eq!(
        cell(&draft(listed), model("acme/small"), "solo"),
        json!({"state": "never", "source": {"from": "plan", "id": "acme"}, "locked": null})
    );
}

/// A `subscription` mark says how a model is billed. It is no rule of the page,
/// so it still counts when the model inherits its plan's rules.
#[test]
fn an_inherited_state_keeps_the_models_own_billing_mark() {
    let text = r#"{
        "providers": {"tolled": {"subscription": true}},
        "models": {"tolled/one": {"subscription": false, "pin_only": false}}
    }"#;
    let next = after(text, &[rule(json!("tolled/one"), "solo", "inherit")]);
    assert_eq!(
        edits(&next),
        json!({"/models/tolled~1one/pin_only_for": ["solo"]})
    );
    assert_eq!(
        cell(&next, model("tolled/one"), "solo"),
        json!({"state": "named", "source": {"from": "built_in"}, "locked": null})
    );
    assert_eq!(cell(&next, plan("tolled"), "solo")["state"], "automatic");
}

/// A name on `automatic_for` has no effect on a model that needs no naming.
/// Leaving it alone keeps the result independent of the order of the clicks.
#[test]
fn a_list_without_an_effect_is_left_alone() {
    let text = r#"{"models": {"acme/large": {"automatic_for": ["solo"]}}}"#;
    assert_eq!(
        edits(&after(text, &[rule(json!("acme/large"), "solo", "named")])),
        json!({"/models/acme~1large/pin_only_for": ["solo"]})
    );
}

/// A plan opening up must not open a model that is kept for other tasks, also
/// when the plan's old rule and the model's own one said the same.
#[test]
fn a_model_kept_for_one_task_stays_so_when_its_plan_allows_more() {
    let text = r#"{
        "providers": {"acme": {"not_for": ["solo"]}},
        "models": {"acme/large": {"only_for": ["tasks.build"]}}
    }"#;
    let next = after(text, &[rule(json!({"plan": "acme"}), "solo", "automatic")]);
    assert_eq!(edits(&next), json!({"/providers/acme": null}));
    assert_eq!(
        cell(&next, model("acme/large"), "solo"),
        json!({"state": "never", "source": {"from": "own"}, "locked": null})
    );
}

/// A list on a model replaces its plan's list. The model still has to follow
/// the plan for every task it has no choice of its own for.
#[test]
fn a_plan_rule_reaches_models_with_lists_for_other_tasks() {
    let text = r#"{"providers": {"acme": {"pin_only": false}}}"#;
    let on_model = rule(json!("acme/large"), "tools.scan", "never");
    let on_plan = rule(json!({"plan": "acme"}), "solo", "never");
    let wanted = json!({
        "/models/acme~1large/not_for": ["solo", "tools.scan"],
        "/providers/acme/not_for": ["solo"],
    });
    let next = after(text, &[on_model.clone(), on_plan.clone()]);
    assert_eq!(edits(&next), wanted);
    assert_eq!(
        edits(&after(text, &[on_plan.clone(), on_model.clone()])),
        wanted
    );
    let effects = json!(next.changes(&subjects()).rules);
    assert!(
        effects.as_array().unwrap().contains(&json!({
            "kind": "rule", "target": {"model": "acme/large"}, "task": "solo",
            "before": "automatic", "after": "never",
        })),
        "{effects}"
    );

    // A choice for the model itself survives, and the plan's undo leaves it.
    let own = rule(json!("acme/large"), "solo", "named");
    let undo = rule(json!({"plan": "acme"}), "solo", "automatic");
    let kept = after(text, &[own.clone(), on_plan.clone()]);
    assert_eq!(cell(&kept, model("acme/large"), "solo")["state"], "named");
    assert_eq!(
        edits(&after(text, &[own, on_plan.clone(), undo.clone()])),
        json!({"/models/acme~1large/pin_only_for": ["solo"]})
    );

    // A saved choice that an edited plan happens to agree with stays saved.
    let saved = r#"{"models": {"acme/large": {"not_for": ["solo"]}}}"#;
    assert_eq!(edits(&after(saved, &[on_plan, undo])), json!({}));
}

#[test]
fn an_order_is_written_with_its_mode_and_kept_for_later() {
    let order =
        json!({"kind": "task_order", "task": "solo", "order": ["tolled/one", "acme/small:high"]});
    let next = after(FIXTURE, &[order.clone()]);
    assert_eq!(
        edits(&next),
        json!({
            "/consumers/solo/ladder": ["tolled/one", "acme/small:high"],
            "/consumers/solo/mode": "ladder",
        })
    );
    let subjects = subjects();
    let view = View::new(&next, &subjects);
    assert_eq!(view.choice("solo").value, Choice::Order);
    assert_eq!(view.order("solo").value, ["tolled/one", "acme/small:high"]);
    let automatic = json!({"kind": "task_choice", "task": "solo", "choice": "automatic"});
    let next = after(FIXTURE, &[order, automatic]);
    assert_eq!(
        edits(&next),
        json!({"/consumers/solo/ladder": ["tolled/one", "acme/small:high"]}),
        "a task without a mode chooses automatically already"
    );
    // A module's declared order can't use models that must be named, so the
    // same order chosen by a person is written.
    let next = after(
        FIXTURE,
        &[json!({"kind": "task_order", "task": "tasks.declared", "order": ["acme/small"]})],
    );
    assert_eq!(
        edits(&next),
        json!({
            "/consumers/tasks.declared/ladder": ["acme/small"],
            "/consumers/tasks.declared/mode": "ladder",
        })
    );
    for (task, order, problem) in [
        ("solo", json!([]), ChangeProblem::OrderEmpty),
        ("solo", json!(["acme"]), ChangeProblem::OrderInvalid),
        ("solo", json!(["acme/small:"]), ChangeProblem::OrderInvalid),
        ("head", json!(["acme/small"]), ChangeProblem::ChosenInChat),
        (
            "prefrontal.athena",
            json!(["acme/small"]),
            ChangeProblem::NoChoice,
        ),
        (
            "tasks.fixed",
            json!(["acme/small"]),
            ChangeProblem::FixedModel,
        ),
        (
            "tasks.unheard",
            json!(["acme/small"]),
            ChangeProblem::UnknownTask,
        ),
    ] {
        assert_eq!(
            refused(
                FIXTURE,
                json!({"kind": "task_order", "task": task, "order": order})
            ),
            problem,
            "{task} {order}"
        );
    }
}

#[test]
fn a_task_switches_between_choosing_and_its_order() {
    let choose =
        |task: &str, choice: &str| json!({"kind": "task_choice", "task": task, "choice": choice});
    let automatic = choose("tasks.review", "automatic");
    assert_eq!(
        edits(&after(FIXTURE, &[automatic.clone()])),
        json!({"/consumers/tasks.review/mode": "demand"})
    );
    assert_eq!(
        edits(&after(
            FIXTURE,
            &[automatic, choose("tasks.review", "order")]
        )),
        json!({})
    );
    // A declared order applies until the settings say otherwise.
    let subjects = subjects();
    let declared = draft(FIXTURE);
    let choice = View::new(&declared, &subjects).choice("tasks.declared");
    assert_eq!(
        (choice.value, choice.source),
        (Choice::Order, Source::BuiltIn)
    );
    assert_eq!(
        edits(&after(FIXTURE, &[choose("tasks.declared", "automatic")])),
        json!({"/consumers/tasks.declared/mode": "demand"})
    );
    for (task, choice, problem) in [
        ("solo", "order", ChangeProblem::OrderEmpty),
        ("solo", "sometimes", ChangeProblem::UnknownValue),
        ("solo", "chat", ChangeProblem::UnknownValue),
        ("head", "automatic", ChangeProblem::ChosenInChat),
        ("prefrontal.lab", "automatic", ChangeProblem::NoChoice),
        ("tasks.fixed", "automatic", ChangeProblem::FixedModel),
    ] {
        assert_eq!(
            refused(FIXTURE, choose(task, choice)),
            problem,
            "{task} {choice}"
        );
    }
}

#[test]
fn below_the_bar_and_speed_are_written_only_when_they_differ() {
    let bar =
        |task: &str, action: &str| json!({"kind": "below_bar", "task": task, "action": action});
    let subjects = subjects();
    assert_eq!(
        edits(&after(FIXTURE, &[bar("tasks.build", "best_effort")])),
        json!({"/consumers/tasks.build/below_bar": null})
    );
    assert_eq!(
        edits(&after(FIXTURE, &[bar("solo", "best_effort")])),
        json!({})
    );
    let next = after(FIXTURE, &[bar("tasks", "refuse")]);
    let inherited = View::new(&next, &subjects).below_bar("tasks.review");
    assert_eq!(
        (inherited.value, inherited.source),
        (BelowBarPolicy::Refuse, Source::Task { id: "tasks".into() })
    );
    assert_eq!(
        refused(FIXTURE, bar("solo", "maybe")),
        ChangeProblem::UnknownValue
    );

    let speed = |task: &str, speed: &str| json!({"kind": "speed", "task": task, "speed": speed});
    let next = after(FIXTURE, &[speed("tasks.build", "fast")]);
    assert_eq!(
        edits(&next),
        json!({"/consumers/tasks.build/service_tier": "fast"})
    );
    let set = View::new(&next, &subjects).speed("tasks.build");
    assert_eq!((set.value, set.source), (Tier::Fast, Source::Own));
    for changes in [
        vec![
            speed("tasks.build", "fast"),
            speed("tasks.build", "standard"),
        ],
        vec![speed("solo", "standard")],
    ] {
        assert_eq!(edits(&after(FIXTURE, &changes)), json!({}));
    }
    // Here the plan's speed applies to a task that names none.
    let fast_plan = r#"{"providers": {"acme": {"service_tier": "fast"}}}"#;
    assert_eq!(
        edits(&after(fast_plan, &[speed("solo", "standard")])),
        json!({"/consumers/solo/service_tier": "standard"})
    );
    assert_eq!(
        refused(FIXTURE, speed("solo", "warp")),
        ChangeProblem::UnknownValue
    );
}

#[test]
fn a_task_names_the_plans_and_models_that_run_at_another_speed() {
    let settings = r#"{
        "consumers": {
            "tasks": {"service_tiers": {"tolled": "ultrafast", "tolled/one": "ultrafast"}},
            "tasks.build": {"service_tier": "fast"}
        },
        "providers": {"acme": {"service_tier": "fast"}, "nobody": {"service_tier": "fast"}},
        "models": {"acme/small": {"service_tier": "standard"}, "acme/large": {"service_tier": "fast"}}
    }"#;
    let subjects = subjects();
    let draft = after(settings, &[]);
    let view = View::new(&draft, &subjects);
    let exceptions = |task: &str| json!(view.speed_exceptions(task));
    // The speed of a plan or a model holds where the task has none.
    assert_eq!(view.speed("solo").value, Tier::Standard);
    let of_the_plan = json!([
        {"target": {"plan": "acme"}, "value": "fast"},
        {"target": {"model": "acme/small"}, "value": "standard"},
    ]);
    assert_eq!(exceptions("solo"), of_the_plan);
    let tolled = json!({"target": {"plan": "tolled"}, "value": "ultrafast"});
    let mut with_tolled = of_the_plan.as_array().unwrap().clone();
    with_tolled.push(tolled.clone());
    assert_eq!(exceptions("tasks.review"), json!(with_tolled));
    // A task's own speed comes before those rules, but not before one that a
    // broader task sets for a single plan.
    assert_eq!(view.speed("tasks.build").value, Tier::Fast);
    assert_eq!(exceptions("tasks.build"), json!([tolled]));
    let plain = after(FIXTURE, &[]);
    let view = View::new(&plain, &subjects);
    assert_eq!(view.speed_exceptions("solo"), []);
}

#[test]
fn plan_settings_fall_back_to_the_general_or_built_in_value() {
    let subjects = subjects();
    let keep =
        |plan: &str, percent: Value| json!({"kind": "keep_free", "plan": plan, "percent": percent});
    assert_eq!(
        edits(&after(FIXTURE, &[keep("acme", json!(0))])),
        json!({"/providers/acme/keep_free_percent": null})
    );
    assert_eq!(
        edits(&after(FIXTURE, &[keep("tolled", json!(20))])),
        json!({"/providers/tolled/keep_free_percent": 20})
    );
    assert_eq!(
        edits(&after(FIXTURE, &[keep("acme", json!(10.0))])),
        json!({})
    );
    for (plan, percent, problem) in [
        ("acme", json!(100.5), ChangeProblem::UnknownValue),
        ("acme", json!(-1), ChangeProblem::UnknownValue),
        ("nobody", json!(1), ChangeProblem::UnknownPlan),
    ] {
        assert_eq!(refused(FIXTURE, keep(plan, percent)), problem);
    }

    let strategy = |plan: Value, strategy: &str| json!({"kind": "strategy", "plan": plan, "strategy": strategy});
    let next = after(FIXTURE, &[strategy(json!(null), "round_robin")]);
    assert_eq!(edits(&next), json!({"/accounts/strategy": "round_robin"}));
    let view = View::new(&next, &subjects);
    let sources = [None, Some("tolled"), Some("acme")].map(|plan| {
        let setting = view.strategy(plan);
        (setting.value, setting.source)
    });
    assert_eq!(
        sources,
        [
            (AccountStrategy::RoundRobin, Source::Own),
            (AccountStrategy::RoundRobin, Source::All),
            (AccountStrategy::Hybrid, Source::Own),
        ]
    );
    assert_eq!(
        edits(&after(FIXTURE, &[strategy(json!("acme"), "sticky")])),
        json!({"/providers/acme/accounts/strategy": null})
    );
    assert_eq!(
        refused(FIXTURE, strategy(json!("acme"), "loyal")),
        ChangeProblem::UnknownValue
    );

    let order =
        |plan: &str, ids: Value| json!({"kind": "account_order", "plan": plan, "account_ids": ids});
    assert_eq!(
        edits(&after(FIXTURE, &[order("acme", json!(["a", "b"]))])),
        json!({"/providers/acme/accounts/order": ["a", "b"]})
    );
    assert_eq!(
        edits(&after(FIXTURE, &[order("acme", json!([]))])),
        json!({"/providers/acme/accounts/order": null})
    );
    let both = [order("acme", json!([])), strategy(json!("acme"), "sticky")];
    assert_eq!(
        edits(&after(FIXTURE, &both)),
        json!({"/providers/acme/accounts": null}),
        "the accounts entry goes with its last field"
    );
}

#[test]
fn paid_use_is_switched_for_the_plan_and_the_models_that_follow_it() {
    let paid = |plan: &str, on: bool| json!({"kind": "paid_automatic", "plan": plan, "on": on});
    let on = after(FIXTURE, &[paid("tolled", true)]);
    assert_eq!(edits(&on), json!({"/providers/tolled/pin_only": false}));
    assert_eq!(cell(&on, model("tolled/two"), "solo")["state"], "automatic");
    assert_eq!(
        edits(&after(
            FIXTURE,
            &[paid("tolled", true), paid("tolled", false)]
        )),
        json!({})
    );
    assert_eq!(refused(FIXTURE, paid("acme", true)), ChangeProblem::NotPaid);
    let subjects = subjects();
    assert_eq!(View::new(&on, &subjects).paid_automatic("acme"), None);

    // A key whose usage a subscription includes is no pay-per-use plan.
    let mut covered = subjects;
    covered.plans.get_mut("tolled").unwrap().key_plan_covered = true;
    let text = r#"{"providers": {"tolled": {"pin_only": false}}}"#;
    let included = draft(text);
    assert_eq!(
        View::new(&included, &covered).paid_automatic("tolled"),
        None
    );
    for on in [true, false] {
        assert_eq!(
            reason(included.change(&covered, &change(paid("tolled", on)))),
            ChangeProblem::NotPaid
        );
    }
}

#[test]
fn panel_seats_change_the_leading_models_and_keep_the_rest() {
    let seats = |task: &str, class: &str, wanted: u64| json!({"kind": "panel_seats", "task": task, "class": class, "wanted": wanted});
    let athena = "prefrontal.athena";
    let next = after(FIXTURE, &[seats(athena, "audit", 5)]);
    assert_eq!(
        edits(&next),
        json!({
            "/panels/audit/by": "iq",
            "/panels/audit/extra": 1,
            "/panels/audit/extra_by": "random",
            "/panels/audit/floor": 80,
            "/panels/audit/top_k": 4,
        })
    );
    assert!(
        next.changes(&subjects()).other.is_empty(),
        "the repeated built-in fields are no change"
    );
    let subjects = subjects();
    let view = View::new(&next, &subjects);
    assert_eq!(view.panel_seats("audit").unwrap().value, 5);
    assert_eq!(view.panel_seats("explain").unwrap().source, Source::BuiltIn);
    assert_eq!(
        edits(&after(
            FIXTURE,
            &[seats(athena, "audit", 5), seats(athena, "audit", 3)]
        )),
        json!({})
    );
    assert_eq!(
        edits(&after(FIXTURE, &[seats(athena, "spec", 4)])),
        json!({"/panels/spec/top_k": 3})
    );
    for (task, class, wanted, problem) in [
        (athena, "audit", 1, ChangeProblem::SeatsOutOfRange),
        (athena, "audit", 9, ChangeProblem::SeatsOutOfRange),
        (athena, "lab", 3, ChangeProblem::UnknownClass),
        ("prefrontal.lab", "audit", 3, ChangeProblem::UnknownClass),
        ("solo", "audit", 3, ChangeProblem::UnknownClass),
    ] {
        assert_eq!(refused(FIXTURE, seats(task, class, wanted)), problem);
    }
}

#[test]
fn a_reset_removes_the_pages_own_fields_and_nothing_else() {
    let text = r#"{
        "consumers": {
            "solo": {"mode": "ladder", "ladder": ["acme/small"], "below_bar": "refuse", "service_tier": "fast", "iq": 7},
            "tools.map": {"service_tier": "fast"}
        },
        "providers": {"acme": {
            "pin_only": true, "pin_only_for": ["head"], "not_for": ["solo"], "only_for": ["solo", "tools", "head"],
            "automatic_for": ["tools"], "keep_free_percent": 5, "prompt_cache": false,
            "accounts": {"strategy": "ordered", "order": ["a"], "paid_credits": true}
        }},
        "models": {"acme/large": {"elo": 1700, "not_for": ["solo", "tools.map"]}}
    }"#;
    assert_eq!(
        edits(&after(text, &[json!({"kind": "reset", "task": "solo"})])),
        json!({
            "/consumers/solo/below_bar": null, "/consumers/solo/ladder": null,
            "/consumers/solo/mode": null, "/consumers/solo/service_tier": null,
        })
    );
    assert_eq!(
        edits(&after(
            text,
            &[json!({"kind": "reset", "task": "tools.map"})]
        )),
        json!({"/consumers/tools.map": null})
    );
    assert_eq!(
        edits(&after(
            text,
            &[json!({"kind": "reset", "model": "acme/large"})]
        )),
        json!({"/models/acme~1large/not_for": null})
    );
    let next = after(text, &[json!({"kind": "reset", "plan": "acme"})]);
    assert_eq!(
        edits(&next),
        json!({
            // The plan blocked `solo`; the model only repeated that.
            "/models/acme~1large/not_for": ["tools.map"],
            "/providers/acme/accounts/order": null,
            "/providers/acme/accounts/strategy": null,
            "/providers/acme/automatic_for": null,
            "/providers/acme/keep_free_percent": null,
            "/providers/acme/not_for": null,
            "/providers/acme/only_for": null,
            "/providers/acme/pin_only": null,
            "/providers/acme/pin_only_for": null,
        })
    );
    for (value, problem) in [
        (
            json!({"kind": "reset", "task": "nobody"}),
            ChangeProblem::UnknownTask,
        ),
        (
            json!({"kind": "reset", "model": "acme/none"}),
            ChangeProblem::UnknownModel,
        ),
        (
            json!({"kind": "reset", "plan": "nobody"}),
            ChangeProblem::UnknownPlan,
        ),
        (json!({"kind": "reset"}), ChangeProblem::Malformed),
        (
            json!({"kind": "reset", "task": "solo", "plan": "acme"}),
            ChangeProblem::Malformed,
        ),
    ] {
        assert_eq!(refused(text, value), problem);
    }
}

#[test]
fn unknown_names_and_shapes_have_their_own_reasons() {
    for (value, problem) in [
        (
            rule(json!("acme/small"), "nobody", "never"),
            ChangeProblem::UnknownTask,
        ),
        (
            rule(json!("acme/none"), "solo", "never"),
            ChangeProblem::UnknownModel,
        ),
        (
            rule(json!({"plan": "nobody"}), "solo", "never"),
            ChangeProblem::UnknownPlan,
        ),
        (
            rule(json!("acme/small"), "solo", "often"),
            ChangeProblem::UnknownValue,
        ),
        (
            rule(json!({"plan": "acme"}), "solo", "inherit"),
            ChangeProblem::NothingToInherit,
        ),
        // The settings give this task exactly this model, so it can't be barred.
        (
            rule(json!("acme/large"), "tasks.fixed", "never"),
            ChangeProblem::SettingsRefused,
        ),
    ] {
        assert_eq!(refused(FIXTURE, value.clone()), problem, "{value}");
    }
    for value in [
        json!({"kind": "repaint"}),
        json!({"kind": "strategy", "strategy": "sticky"}),
        json!({"kind": "quality_scale"}),
        json!({"kind": "speed", "task": "solo", "speed": "fast", "more": 1}),
    ] {
        let Err(refusal) = Change::parse(value.clone()) else {
            panic!("{value} was read");
        };
        let body = subc_protocol::ErrorBody::from(refusal);
        assert_eq!(body.code, "invalid_change");
        assert_eq!(body.detail.unwrap()["reason"], "malformed");
    }
}

/// The daemon takes a whole top-level setting either from this computer or
/// from the value set for all computers.
#[test]
fn a_map_set_for_all_computers_is_served_locked_and_refused() {
    let fleet = json!({
        "providers": {"acme": {"not_for": ["solo"], "accounts": {"strategy": "ordered"}}},
        "consumers": {"solo": {"service_tier": "fast"}},
        "quality_at_100": 2100,
    });
    let own = r#"{"models": {"acme/large": {"not_for": ["tools.map"]}}}"#;
    let subjects = subjects();
    let draft = Draft::unedited(&saved_layers(Some(own), Some(&fleet)));
    let view = View::new(&draft, &subjects);
    assert_eq!(
        json!(view.cell(&plan("acme"), "solo")),
        json!({"state": "never", "source": {"from": "all_computers"}, "locked": "set_for_all_computers"})
    );
    // This computer owns the models, so a cell there can still be changed.
    assert_eq!(
        json!(view.cell(&model("acme/small"), "solo")),
        json!({"state": "never", "source": {"from": "all_computers"}, "locked": null})
    );
    let speed = view.speed("solo");
    assert_eq!(
        (speed.value, speed.source, speed.locked),
        (
            Tier::Fast,
            Source::AllComputers,
            Some(Locked::SetForAllComputers)
        )
    );
    assert_eq!(view.strategy(Some("acme")).source, Source::AllComputers);
    for value in [
        rule(json!({"plan": "acme"}), "solo", "automatic"),
        json!({"kind": "paid_automatic", "plan": "tolled", "on": true}),
        json!({"kind": "strategy", "plan": "acme", "strategy": "sticky"}),
        json!({"kind": "keep_free", "plan": "acme", "percent": 3}),
        json!({"kind": "speed", "task": "solo", "speed": "fast"}),
        json!({"kind": "task_choice", "task": "solo", "choice": "automatic"}),
        json!({"kind": "reset", "plan": "acme"}),
        json!({"kind": "reset", "task": "solo"}),
    ] {
        assert_eq!(
            reason(draft.change(&subjects, &change(value.clone()))),
            ChangeProblem::SetForAllComputers,
            "{value}"
        );
    }

    let scale = view.quality_scale();
    assert_eq!(
        (scale.value, scale.source, scale.locked),
        (Some(2100.0), Source::AllComputers, None)
    );
    let set = |score| change(json!({"kind": "quality_scale", "top_score": score}));
    let own_scale = draft.change(&subjects, &set(json!(1900))).unwrap();
    assert_eq!(edits(&own_scale), json!({"/quality_at_100": 1900}));
    assert_eq!(
        View::new(&own_scale, &subjects).quality_scale().source,
        Source::Own
    );
    for score in [json!(null), json!(2100)] {
        let back = own_scale.change(&subjects, &set(score)).unwrap();
        assert_eq!(edits(&back), json!({}));
    }
}

/// Removing this computer's last rule for a model brings back every model rule
/// set for all computers, including rules for other cells.
#[test]
fn removing_the_last_own_field_brings_the_values_for_all_computers_back() {
    let fleet = json!({"models": {
        "acme/large": {"not_for": ["tools.map"]},
        "acme/small": {"not_for": ["solo"]},
    }});
    let own = r#"{"models": {"acme/large": {"not_for": ["solo"]}}}"#;
    let subjects = subjects();
    let draft = Draft::unedited(&saved_layers(Some(own), Some(&fleet)));
    let next = draft
        .change(
            &subjects,
            &change(rule(json!("acme/large"), "solo", "inherit")),
        )
        .unwrap();
    assert_eq!(edits(&next), json!({"/models": null}));
    let config = delivered(Some(own), Some(&fleet), next.edits());
    let read = |model: &str, task| selected(&config, &subjects, &Target::Model(model.into()), task);
    assert_eq!(read("acme/large", "solo"), CellState::Automatic);
    assert_eq!(read("acme/large", "tools.map"), CellState::Never);
    assert_eq!(read("acme/small", "solo"), CellState::Never);
    let changed: Vec<_> = next
        .changes(&subjects)
        .rules
        .into_iter()
        .map(|effect| (effect.target.key().to_owned(), effect.task))
        .collect();
    assert_eq!(
        changed,
        [
            ("acme/large", "solo"),
            ("acme/large", "tools.map"),
            ("acme/small", "solo")
        ]
        .map(|(model, task)| (model.to_owned(), task.to_owned()))
    );

    // Here the returned value would give another state than the one asked for,
    // so this computer keeps a map of its own, which is empty.
    let fleet = json!({"models": {"acme/large": {"not_for": ["solo"]}}});
    let draft = Draft::unedited(&saved_layers(Some(own), Some(&fleet)));
    let next = draft
        .change(
            &subjects,
            &change(rule(json!("acme/large"), "solo", "automatic")),
        )
        .unwrap();
    assert_eq!(edits(&next), json!({"/models/acme~1large": null}));
    let config = delivered(Some(own), Some(&fleet), next.edits());
    assert_eq!(
        selected(&config, &subjects, &model("acme/large"), "solo"),
        CellState::Automatic
    );
}
