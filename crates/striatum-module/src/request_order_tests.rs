use std::future::Future;
use std::pin::pin;
use std::task::{Context, Poll, Waker};

use serde_json::json;

use super::*;

const RUNNER: &str = "reserved:example-runner";
const OTHER: &str = "reserved:other-runner";

fn question(id: &str) -> Value {
    json!({"method":"route.account_for","params":{"admission_id":id}})
}

fn release(id: &str) -> Value {
    json!({"method":"route.account_release","params":{"admission_id":id}})
}

fn report(kind: &str, id: &str) -> Value {
    json!({"method":"route.account_observe","params":{"kind":kind,"admission_id":id}})
}

fn is_ready(wait: std::pin::Pin<&mut impl Future<Output = ()>>) -> bool {
    wait.poll(&mut Context::from_waker(Waker::noop())) == Poll::Ready(())
}

#[test]
fn only_questions_and_ends_of_a_named_admission_have_an_order() {
    let step = |kind| {
        Some(Step {
            admission_id: "a".into(),
            kind,
        })
    };
    for mode in [
        json!(null),
        json!("admit"),
        json!("renew"),
        json!("reassign"),
    ] {
        let mut request = question("a");
        request["params"]["mode"] = mode;
        assert_eq!(Step::of(&request), step(StepKind::Question), "{request}");
    }
    assert_eq!(Step::of(&release("a")), step(StepKind::Release));
    assert_eq!(
        Step::of(&report("run_finished", "a")),
        step(StepKind::Finish)
    );

    let mut moving = question("a");
    moving["params"]["mode"] = json!("continue");
    for request in [
        moving,
        report("admission_started", "a"),
        report("attempt", "a"),
        json!({"method":"route.account_status","params":{"admission_id":"a"}}),
        json!({"method":"route.account_release","params":{}}),
        json!({"method":"route.account_release"}),
        json!({"params":{"admission_id":"a"}}),
        json!([]),
        Value::Null,
    ] {
        assert_eq!(Step::of(&request), None, "{request}");
    }
}

#[test]
fn release_can_pass_an_earlier_linked_question_but_finish_cannot() {
    let mut linked = question("a");
    linked["params"]["other_key"] = json!({"admission_id":"source", "limited_keys":["key"]});
    for (earlier, later, starts) in [
        (linked.clone(), release("a"), true),
        (linked.clone(), report("run_finished", "a"), false),
        (release("a"), linked, false),
    ] {
        let order = ArrivalOrder::default();
        let [first, second] = [order.arrive(RUNNER), order.arrive(RUNNER)];
        assert!(!second.read(&later), "the first request has not been read");
        first.read(&earlier);
        assert_eq!(
            is_ready(pin!(second.turn())),
            starts,
            "{earlier} then {later}"
        );
    }
}

#[test]
fn a_later_request_waits_only_when_one_of_the_two_ends_the_admission() {
    for (earlier, later, starts) in [
        (question("a"), release("a"), false),
        (question("a"), report("run_finished", "a"), false),
        (release("a"), question("a"), false),
        (release("a"), release("a"), false),
        (question("a"), question("a"), true),
        (question("a"), release("b"), true),
        (release("a"), question("b"), true),
    ] {
        let order = ArrivalOrder::default();
        let [first, second] = [order.arrive(RUNNER), order.arrive(RUNNER)];
        assert!(first.read(&earlier), "nothing came before {earlier}");
        assert_eq!(second.read(&later), starts, "{earlier} then {later}");
        let mut turn = pin!(second.turn());
        assert_eq!(is_ready(turn.as_mut()), starts);
        drop(first);
        assert!(is_ready(pin!(second.turn())), "{earlier} then {later}");
        assert!(starts || is_ready(turn), "{earlier} then {later}");
    }
}

#[test]
fn an_unread_request_holds_a_later_one_only_until_it_was_read() {
    for (earlier, starts) in [
        (question("b"), true),
        (Value::Null, true),
        (question("a"), false),
    ] {
        let order = ArrivalOrder::default();
        let [first, second] = [order.arrive(RUNNER), order.arrive(RUNNER)];
        assert!(!second.read(&release("a")));
        let mut turn = pin!(second.turn());
        assert!(!is_ready(turn.as_mut()));
        first.read(&earlier);
        assert_eq!(is_ready(turn.as_mut()), starts, "{earlier}");
    }
}

#[test]
fn a_request_without_an_order_and_another_caller_never_wait() {
    let order = ArrivalOrder::default();
    let _unread = order.arrive(RUNNER);
    let read = order.arrive(RUNNER);
    assert!(!read.read(&question("a")));
    assert_eq!(order.waiting(), 1);
    assert!(order
        .arrive(RUNNER)
        .read(&json!({"method":"route.select","params":{}})));
    assert!(order.arrive(OTHER).read(&release("a")));
}

#[test]
fn a_connections_order_is_its_own() {
    let [one, two] = [ArrivalOrder::default(), ArrivalOrder::default()];
    let _unread = one.arrive(RUNNER);
    assert!(two.arrive(RUNNER).read(&release("a")));
}

/// A request can end without an answer: its handler panics, or its task is
/// dropped before anybody read the body.
#[test]
fn nothing_is_left_of_a_request_that_ended_in_any_way() {
    let order = ArrivalOrder::default();
    let unread = order.arrive(RUNNER);
    let panics = order.arrive(RUNNER);
    let last = order.arrive(RUNNER);
    panics.read(&question("a"));
    last.read(&release("a"));
    let mut turn = Box::pin(last.turn());
    assert!(!is_ready(turn.as_mut()));
    drop(unread);
    assert!(!is_ready(turn.as_mut()));
    std::thread::spawn(move || {
        let _panics = panics;
        panic!("injected handler panic");
    })
    .join()
    .unwrap_err();
    assert!(is_ready(turn.as_mut()));
    drop(turn);
    drop(last);
    assert_eq!(order.pending(), 0);
}
