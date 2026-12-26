//! Requests about one admission take effect in the order they arrived, on
//! whichever routes of the runner's connection they came. The earlier request is
//! held at a chosen point, so that the later ones have every chance to overtake it.

use crate::test_thread_state::{HeldAt, LifecycleProbe, LIFECYCLE_PROBE};

use super::*;

const LATER_HOLD: &str = "fixture-later-hold";

/// Longer than any request here takes. It only ends a test that is stuck.
const STUCK: Duration = Duration::from_secs(60);

/// The connection to the daemon: one frame loop and one queue of answers for all
/// routes.
struct Connection {
    harness: Arc<Harness>,
    writer: mpsc::Sender<Frame>,
    replies: mpsc::Receiver<Frame>,
    probe: Arc<LifecycleProbe>,
    answers: Vec<(u64, FrameType, Value)>,
    sent: u64,
}

impl Connection {
    fn new(subject: &KitSubject) -> Self {
        let (writer, replies) = mpsc::channel(16);
        let probe = Arc::new(LifecycleProbe::default());
        LIFECYCLE_PROBE.with(|slot| slot.replace(Some(probe.clone())));
        Self {
            harness: subject.harness(),
            writer,
            replies,
            probe,
            answers: Vec::new(),
            sent: 0,
        }
    }

    /// Stop the next request at `at` until the returned sender is dropped.
    fn hold_next(&self, at: HeldAt) -> std::sync::mpsc::Sender<()> {
        let (gate, held) = std::sync::mpsc::channel();
        let mut requests = self.probe.held_requests.lock().unwrap();
        requests.push((at, self.sent + 1, held));
        gate
    }

    /// Have the frame loop take a request without waiting for its answer.
    async fn send(&mut self, route: &Route, method: &str, params: &Value) -> u64 {
        self.sent += 1;
        let mut frame = route.request_frame(method, params);
        // Each route counts its own requests, but the answers share a queue here.
        frame.header.corr = self.sent;
        let harness = &self.harness;
        let serving = crate::handle_frame(
            frame,
            &self.writer,
            &harness.quota_cache,
            &harness.store,
            &harness.routes,
            &Arc::new(Mutex::new(None)),
            &harness.config_path_for_test(),
            &harness.credentials(),
            &harness.catalog_health,
        )
        .await
        .unwrap();
        assert!(serving);
        self.sent
    }

    fn take(&mut self, reply: Frame) {
        self.answers.push((
            reply.header.corr,
            reply.header.ty,
            serde_json::from_slice(&reply.body).unwrap(),
        ));
    }

    /// Wait until `count` requests were answered in all.
    async fn answered(&mut self, count: usize) {
        while self.answers.len() < count {
            let reply = tokio::time::timeout(STUCK, self.replies.recv())
                .await
                .expect("a request is stuck")
                .unwrap();
            self.take(reply);
        }
    }

    /// Wait until `count` requests were answered or found that they have to wait.
    async fn settled(&mut self, count: usize) {
        let started = std::time::Instant::now();
        loop {
            while let Ok(reply) = self.replies.try_recv() {
                self.take(reply);
            }
            if self.answers.len() + self.waiting() >= count {
                return;
            }
            assert!(started.elapsed() < STUCK, "a request is stuck");
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    }

    fn waiting(&self) -> usize {
        self.harness.routes.arrivals().waiting()
    }

    /// Every request is over, and nothing is remembered of any of them.
    async fn nothing_pending(&self) {
        let started = std::time::Instant::now();
        while self.harness.routes.arrivals().pending() > 0 {
            assert!(started.elapsed() < STUCK, "a finished request is kept");
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    }

    fn order(&self) -> Vec<u64> {
        self.answers.iter().map(|(corr, ..)| *corr).collect()
    }

    fn answer(&self, corr: u64) -> (FrameType, &Value) {
        let (_, ty, body) = self
            .answers
            .iter()
            .find(|(answered, ..)| *answered == corr)
            .expect("the request was answered");
        (*ty, body)
    }

    fn is_open(&self, id: &str) -> bool {
        crate::account_state::snapshot(self.harness.store())
            .unwrap()
            .admissions
            .open_admission(&format!("reserved:{}", fixture::RUNNER_ONE), id)
            .is_some()
    }
}

fn release(id: &str) -> (&'static str, Value) {
    ("route.account_release", json!({"admission_id":id}))
}

fn finished(id: &str, caller_bearing: bool) -> (&'static str, Value) {
    let mut params = json!({"kind":"run_finished","event_id":"end","admission_id":id});
    if caller_bearing {
        params["caller"] = json!({"runner":fixture::RUNNER_ONE});
    }
    ("route.account_observe", params)
}

fn returned(hold: &str) -> Value {
    json!({"method":"budget.release","params":{"hold_id":hold}})
}

/// What the Spending Tracker was asked besides its verdicts.
fn taken_back(owner: &Provider) -> Vec<Value> {
    let calls = owner.calls.lock().unwrap();
    calls
        .iter()
        .filter(|call| call["method"] != "budget.verdict")
        .cloned()
        .collect()
}

/// A run can ask on the route of its work's project and give up on the runner's
/// own route. It gives up twice, and both attempts come before the grant.
#[tokio::test]
async fn an_end_that_arrives_later_takes_back_what_the_question_leaves() {
    let id = "fixture-given-up";
    for (case, (method, end)) in [
        ("release", release(id)),
        ("run_finished", finished(id, false)),
        ("caller-bearing run_finished", finished(id, true)),
    ] {
        for held_at in [HeldAt::Unread, HeldAt::Read] {
            for card in [false, true] {
                let case = format!("{case}, {held_at:?}, card={card}");
                let (subject, runner) = setup(true, true).await;
                let (verdict, returned, expected) = if card {
                    (
                        json!({"decision":"pending","limit":limit(),"card_id":"fixture-card"}),
                        json!({"withdrawn":true}),
                        json!({"method":"budget.withdraw","params":{"request_id":id}}),
                    )
                } else {
                    (allow(), json!({"released":true}), returned(HOLD))
                };
                let owner = Provider::register(
                    &subject.harness(),
                    running_owner(),
                    vec![Some(verdict), Some(returned)],
                )
                .await;
                let work = subject
                    .harness()
                    .bind(reserved(fixture::RUNNER_ONE), Some(fixture::OTHER_PROJECT))
                    .await;
                let mut connection = Connection::new(&subject);

                let gate = connection.hold_next(held_at);
                let question = connection
                    .send(&work, "route.account_for", &request(id))
                    .await;
                let first = connection.send(&runner, method, &end).await;
                let second = connection.send(&runner, method, &end).await;
                connection.settled(2).await;
                drop(gate);
                connection.answered(3).await;

                assert!(!connection.is_open(id), "{case}: the grant is still live");
                assert_eq!(taken_back(&owner), [expected], "{case}");
                assert_eq!(connection.order(), [question, first, second], "{case}");
                let granted = if card {
                    FrameType::Error
                } else {
                    FrameType::Response
                };
                assert_eq!(connection.answer(question).0, granted, "{case}");
                for (attempt, released) in [(first, true), (second, false)] {
                    let (ty, answer) = connection.answer(attempt);
                    assert_eq!(ty, FrameType::Response, "{case}: {answer}");
                    if method == "route.account_release" {
                        let release = &answer["result"]["release"];
                        assert_eq!(release["released"], released, "{case}: {answer}");
                    }
                }
                connection.nothing_pending().await;
            }
        }
    }
}

/// The end of an earlier attempt says nothing about a question that comes after it.
#[tokio::test]
async fn an_end_that_arrives_first_leaves_a_later_question_alone() {
    let id = "fixture-asked-again";
    for (method, end) in [release(id), finished(id, false)] {
        for held_at in [HeldAt::Unread, HeldAt::Read] {
            let case = format!("{method}, {held_at:?}");
            let (subject, runner) = setup(true, true).await;
            let owner =
                Provider::register(&subject.harness(), running_owner(), vec![Some(allow())]).await;
            let other = subject
                .harness()
                .bind(reserved(fixture::RUNNER_ONE), None)
                .await;
            let mut connection = Connection::new(&subject);

            let gate = connection.hold_next(held_at);
            let earlier = connection.send(&other, method, &end).await;
            let question = connection
                .send(&runner, "route.account_for", &request(id))
                .await;
            connection.settled(1).await;
            drop(gate);
            connection.answered(2).await;

            assert_eq!(connection.order(), [earlier, question], "{case}");
            let (ty, granted) = connection.answer(question);
            assert_eq!(ty, FrameType::Response, "{case}: {granted}");
            assert_eq!(granted["result"]["budget_hold"]["hold_id"], HOLD, "{case}");
            assert!(connection.is_open(id), "{case}");
            assert_eq!(taken_back(&owner), [] as [Value; 0], "{case}");
            connection.nothing_pending().await;
        }
    }
}

/// While one question is held, everything about other admissions goes on, and so
/// does another runner's request that names the same id.
#[tokio::test]
async fn nothing_unrelated_waits_for_a_slow_question() {
    let (subject, runner) = setup(true, true).await;
    let later = json!({"decision":"allow","hold_id":LATER_HOLD,"hold_expires_at_ms":EXPIRES});
    let owner = Provider::register(
        &subject.harness(),
        running_owner(),
        vec![Some(later), Some(json!({"released":true})), Some(allow())],
    )
    .await;
    let stranger = subject
        .harness()
        .bind(reserved(fixture::RUNNER_TWO), None)
        .await;
    let mut connection = Connection::new(&subject);
    let (slow, quick) = ("fixture-slow", "fixture-quick");

    let unread = connection.hold_next(HeldAt::Unread);
    let gate = connection.hold_next(HeldAt::Read);
    let question = connection
        .send(&runner, "route.account_for", &request(slow))
        .await;
    // Another caller doesn't even wait until the question was read.
    let (method, end) = release(slow);
    let foreign = connection.send(&stranger, method, &end).await;
    connection.answered(1).await;
    assert_eq!(connection.order(), [foreign]);
    // The same runner's requests wait for that, but not for the question itself.
    let other = connection
        .send(&runner, "route.account_for", &request(quick))
        .await;
    connection.settled(2).await;
    assert_eq!(connection.order(), [foreign]);
    drop(unread);
    connection.answered(2).await;
    let (method, end) = release(quick);
    let ended = connection.send(&runner, method, &end).await;
    let described = connection.send(&runner, "role.describe", &json!({})).await;
    connection.answered(4).await;
    let mut answered = connection.order();
    answered[2..].sort_unstable();
    assert_eq!(answered, [foreign, other, ended, described]);
    assert_eq!(taken_back(&owner), [returned(LATER_HOLD)]);
    assert!(!connection.is_open(quick));

    drop(gate);
    connection.answered(5).await;
    let (ty, granted) = connection.answer(question);
    assert_eq!(ty, FrameType::Response, "{granted}");
    assert!(connection.is_open(slow));
    connection.nothing_pending().await;
}

/// A side question has a hold of its own. Its end gives that one back and leaves
/// its parent's.
#[tokio::test]
async fn the_end_of_a_side_question_waits_for_its_grant() {
    let (subject, runner) = setup(true, true).await;
    let later = json!({"decision":"allow","hold_id":LATER_HOLD,"hold_expires_at_ms":EXPIRES});
    let owner = Provider::register(
        &subject.harness(),
        running_owner(),
        vec![Some(allow()), Some(later), Some(json!({"released":true}))],
    )
    .await;
    start_continuation(&runner, "fixture-parent").await;
    let work = subject
        .harness()
        .bind(reserved(fixture::RUNNER_ONE), Some(fixture::OTHER_PROJECT))
        .await;
    let mut connection = Connection::new(&subject);
    let id = "fixture-child";
    let mut child = request(id);
    child["fork_of"] = json!({"admission_id":"fixture-parent"});
    child["hold_wait_max_s"] = json!(0);

    let gate = connection.hold_next(HeldAt::Read);
    let question = connection.send(&work, "route.account_for", &child).await;
    let (method, end) = finished(id, false);
    let ended = connection.send(&runner, method, &end).await;
    connection.settled(1).await;
    drop(gate);
    connection.answered(2).await;

    assert!(!connection.is_open(id));
    assert!(connection.is_open("fixture-parent"));
    assert_eq!(taken_back(&owner), [returned(LATER_HOLD)]);
    assert_eq!(connection.order(), [question, ended]);
    let (ty, granted) = connection.answer(question);
    assert_eq!(ty, FrameType::Response, "{granted}");
}

#[tokio::test]
async fn a_question_whose_handler_panics_lets_its_end_through() {
    let (subject, runner) = setup(false, true).await;
    let mut connection = Connection::new(&subject);
    let id = "fixture-panicking-question";
    crate::account_selection::admission::after_roster_prepared(id, || {
        panic!("injected handler panic")
    });
    let gate = connection.hold_next(HeldAt::Read);
    let question = connection
        .send(&runner, "route.account_for", &request(id))
        .await;
    let (method, end) = release(id);
    let ended = connection.send(&runner, method, &end).await;
    connection.settled(1).await;
    drop(gate);
    connection.answered(2).await;
    assert_eq!(connection.order(), [question, ended]);
    assert_eq!(connection.answer(question).1["code"], "internal_error");
    let (ty, answer) = connection.answer(ended);
    assert_eq!(ty, FrameType::Response, "{answer}");
    connection.nothing_pending().await;
}

/// Two blocking threads, and the held question has one of them. If a waiting
/// request kept the other one, nothing else could be answered.
#[test]
fn waiting_requests_hold_no_blocking_thread() {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .max_blocking_threads(2)
        .build()
        .unwrap();
    runtime.block_on(async {
        let (subject, runner) = setup(false, true).await;
        let mut connection = Connection::new(&subject);
        let id = "fixture-few-threads";
        let gate = connection.hold_next(HeldAt::Read);
        let question = connection
            .send(&runner, "route.account_for", &request(id))
            .await;
        let (method, end) = release(id);
        let mut expected = vec![question];
        for _ in 0..3 {
            expected.push(connection.send(&runner, method, &end).await);
        }
        let described = connection.send(&runner, "role.describe", &json!({})).await;
        // The gate has to open before a failed assertion unwinds, or dropping the
        // runtime would wait for the held thread forever.
        let unrelated = tokio::time::timeout(STUCK, connection.replies.recv()).await;
        drop(gate);
        let unrelated = unrelated.expect("the waiting requests hold every thread");
        assert_eq!(unrelated.unwrap().header.corr, described);
        connection.answered(4).await;
        assert_eq!(connection.order(), expected);
        assert!(!connection.is_open(id));
        connection.nothing_pending().await;
    });
}
