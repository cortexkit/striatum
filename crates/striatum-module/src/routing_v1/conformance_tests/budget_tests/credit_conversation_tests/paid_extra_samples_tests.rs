//! Requests and answers about paid extras for the runners' readers, recorded from
//! the real handlers and compared byte for byte with
//! `test-vectors/route-paid-credits-v1/`.

use super::super::account_change_tests::under_pin;
use super::super::budget_request_vectors_tests::install_deterministic_clocks;
use super::paid_extra_tests::{is_marked, moves_on, naming_caller, plans, started, uses};
use super::*;
use crate::routing_v1::concurrency_samples_tests::verify_samples;
use std::collections::BTreeMap;

const SET: &str = "route-paid-credits-v1";
const UPDATE: &str = "UPDATE_ROUTE_PAID_CREDITS_VECTORS";

#[derive(Default)]
struct Samples(BTreeMap<String, Vec<u8>>);

impl Samples {
    /// Send the request, and keep both bodies under `name`.
    async fn record(
        &mut self,
        harness: &Harness,
        runner: &Route,
        name: &str,
        params: &Value,
        marked: bool,
    ) -> Value {
        let request = runner.request_frame("route.account_for", params);
        let sent = request.body.clone();
        let reply = harness.handle(request).await;
        let body: Value = serde_json::from_slice(&reply.body).unwrap();
        assert_eq!(reply.header.ty, FrameType::Response, "{name}: {body}");
        assert_eq!(is_marked(&body["result"]), marked, "{name}: {body}");
        for (kind, bytes) in [("request", sent), ("reply", reply.body)] {
            let taken = self.0.insert(format!("{name}.{kind}.json"), bytes);
            assert!(taken.is_none(), "{name}");
        }
        body["result"].clone()
    }
}

/// A new run on credit, with and without a named caller, and without a limit.
async fn new_runs(samples: &mut Samples) {
    let (subject, runner) = setup(false, false).await;
    let harness = subject.harness();
    let no_hold = json!({"decision":"allow"});
    let _owner = Provider::register(
        &harness,
        running_owner(),
        vec![Some(allow()), Some(allow()), Some(no_hold)],
    )
    .await;
    plans(100.0, 100.0);
    let params = request("sample-extra");
    let first = samples
        .record(&harness, &runner, "01-admission", &params, true)
        .await;
    let repeat = runner.call("route.account_for", &params).await.1;
    assert_eq!(repeat["result"], first, "a repeat gets the same answer");
    let params = naming_caller(request("sample-extra-caller"));
    samples
        .record(&harness, &runner, "02-admission-caller", &params, true)
        .await;
    let params = request("sample-extra-no-limit");
    samples
        .record(&harness, &runner, "03-admission-no-limit", &params, true)
        .await;
}

/// The plan of a run is used up, and then reset.
async fn renewals(samples: &mut Samples) {
    let (subject, _) = setup(false, false).await;
    let harness = subject.harness();
    let mut for_side_question = allow();
    for_side_question["hold_id"] = json!("fixture-side-question-hold");
    let answers = vec![
        Some(json!({"decision":"allow"})),
        Some(allow()),
        Some(for_side_question),
    ];
    let _owner = Provider::register(&harness, strict_owner(), answers).await;
    let runner = strict_runner(&subject).await;
    plans(10.0, 100.0);
    let params = request("fixture-run");
    let first = samples
        .record(&harness, &runner, "04-run-on-plan", &params, false)
        .await;
    observe(&runner, "admission_started", "fixture-run").await;
    plans(100.0, 100.0);
    let params = under_pin("sample-renewed-extra", "renew", &first);
    let extra = samples
        .record(&harness, &runner, "05-renewal-extra", &params, true)
        .await;
    assert_eq!(extra["account"], first["account"]);
    let mut params = request("sample-side-question");
    params["fork_of"] = json!({"admission_id":"fixture-run"});
    let side = samples
        .record(&harness, &runner, "06-side-question", &params, true)
        .await;
    let [run_hold, side_hold] =
        [&extra, &side].map(|answer| answer["budget_hold"]["hold_id"].as_str().unwrap());
    assert!(!run_hold.is_empty() && !side_hold.is_empty());
    assert_ne!(run_hold, side_hold);
    plans(10.0, 100.0);
    let params = under_pin("sample-renewed-plan", "renew", &extra);
    let covered = samples
        .record(&harness, &runner, "07-renewal-plan", &params, false)
        .await;
    assert_eq!(covered["account"], first["account"]);
}

/// A run leaves a plan for an account that charges extra, and is resumed there.
async fn move_onto_credit(samples: &mut Samples) {
    let (subject, _) = setup(false, false).await;
    let harness = subject.harness();
    let answers = vec![Some(json!({"decision":"allow"})), Some(allow())];
    let _owner = Provider::register(&harness, strict_owner(), answers).await;
    let runner = strict_runner(&subject).await;
    plans(100.0, 10.0);
    let first = started(&runner).await;
    assert!(!is_marked(&first), "{first}");
    let params = moves_on(&first);
    let offer = samples
        .record(&harness, &runner, "08-offer", &params, true)
        .await;
    uses(&runner, &offer).await;
    let params = request("fixture-run");
    let resumed = samples
        .record(&harness, &runner, "09-resumed-after-offer", &params, true)
        .await;
    assert_eq!(resumed["account"]["account_id"], offer["account"]);
}

#[tokio::test]
async fn paid_extra_handler_samples_regenerate_byte_for_byte() {
    let mut samples = Samples::default();
    {
        let _guards = install_deterministic_clocks();
        new_runs(&mut samples).await;
    }
    {
        let _guards = install_deterministic_clocks();
        renewals(&mut samples).await;
    }
    {
        let _guards = install_deterministic_clocks();
        move_onto_credit(&mut samples).await;
    }
    verify_samples(samples.0, SET, UPDATE);
}
