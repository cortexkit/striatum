use super::super::first_wait_tests::{choice, opted_in, wait};
use super::recovered_hold_tests::records;
use super::*;

const NOW: u64 = 1_800_000_000_000;
const FOLDER: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/fixtures/spending-unsettled");

#[derive(Default)]
struct Exchanges(Vec<Value>);

impl Exchanges {
    async fn attempt(&mut self, route: &Route, params: &Value) -> (FrameType, Value) {
        let frame = route.request_frame("route.account_for", params);
        let request: Value = serde_json::from_slice(&frame.body).unwrap();
        let reply = route.harness.handle(frame).await;
        let body: Value = serde_json::from_slice(&reply.body).unwrap();
        self.0.push(json!({
            "request": request,
            "frame_type": format!("{:?}", reply.header.ty),
            "reply": body,
        }));
        (reply.header.ty, body)
    }

    async fn replay(&mut self, route: &Route, params: &Value, granted: &(FrameType, Value)) {
        assert_eq!(self.attempt(route, params).await, *granted);
        let mut bare = params.clone();
        bare.as_object_mut().unwrap().remove("choice");
        assert_eq!(self.attempt(route, &bare).await, *granted);
    }
}

fn compare_recording(name: &str, cases: Vec<Value>) {
    let path = PathBuf::from(FOLDER).join(name);
    let mut bytes = serde_json::to_string_pretty(&cases).unwrap();
    bytes.push('\n');
    if std::env::var_os("UPDATE_SPENDING_UNSETTLED_EXCHANGES").is_some() {
        std::fs::write(&path, bytes).unwrap();
    } else {
        let saved = std::fs::read_to_string(&path).unwrap();
        assert_eq!(bytes, saved, "{}", path.display());
    }
}

fn caller_bearing(params: &mut Value, bearing: bool) {
    if bearing {
        params["caller"] = json!({"runner":fixture::RUNNER_ONE});
    }
}

fn assert_paid(call: &Value, request_id: &str) {
    assert_eq!(call["method"], "budget.verdict", "{call}");
    let params = &call["params"];
    cortexkit_role_budget::decode_verdict_ask(params).unwrap();
    assert_eq!(params["request_id"], request_id, "{call}");
    assert_eq!(params["kind"], "model", "{call}");
    assert!(params["est_cost_nanos"].as_u64().unwrap() > 0, "{call}");
    assert!(params["credential_id"].is_string(), "{call}");
    assert!(params.get("card").is_none(), "{call}");
}

fn same_question(first: &Value, second: &Value) {
    let terms = |mut call: Value| {
        // A fresh allocation probe can name a different decision. The budget
        // question's terms and request id must still be identical.
        call["params"]
            .as_object_mut()
            .unwrap()
            .remove("decision_id");
        call
    };
    assert_eq!(terms(first.clone()), terms(second.clone()));
}

fn effects(subject: &KitSubject) -> cortexkit_role_routing_conformance::SpendCheckEffects {
    spend_kit_tests::effects(&subject.harness()).unwrap()
}

fn assert_admitted(subject: &KitSubject, id: &str) {
    assert!(subject
        .harness()
        .store()
        .account_read(|tx| tx.admission(&principal(), id))
        .unwrap()
        .is_some());
}

#[tokio::test]
async fn unsettled_replays_admit_fork_and_renew_on_both_surfaces() {
    let _clock = crate::InjectedClock::set(NOW);
    let mut cases = Vec::new();
    for mode in ["admit", "fork", "renew"] {
        for bearing in [false, true] {
            let _ids = striatum_store::replay::Inputs::new(NOW as i64).install();
            let (subject, _) = setup(true, true).await;
            let route = opted_in(&subject).await;
            let mut replies = Vec::new();
            if mode != "admit" {
                replies.push(Reply::Now(allow()));
            }
            let mut allowed = allow();
            if mode == "fork" {
                allowed["hold_id"] = json!("fixture-replay-fork-hold");
            }
            replies.extend([
                Reply::Now(wait(json!(1731))),
                Reply::Now(wait(json!(299))),
                Reply::Now(allowed.clone()),
            ]);
            let owner = Provider::script_tracking_bindings(
                &subject.harness(),
                wait_answer_tests::capable(),
                replies,
            )
            .await;
            let id = format!("fixture-replay-{mode}");
            let (mut params, budget_id) = match mode {
                "admit" => (request(&id), id.as_str()),
                "fork" => {
                    start_continuation(&route, "fixture-replay-parent").await;
                    let mut params = request(&id);
                    params["fork_of"] = json!({"admission_id":"fixture-replay-parent"});
                    params["hold_wait_max_s"] = json!(0);
                    (params, id.as_str())
                }
                "renew" => (under_pin(&id, "renew", &started(&route).await), RUN),
                _ => unreachable!(),
            };
            caller_bearing(&mut params, bearing);
            let before = effects(&subject);
            let mut exchanges = Exchanges::default();
            let first = choice(exchanges.attempt(&route, &params).await, Some(1731));
            assert_eq!(effects(&subject), before);
            params["choice"] = first.clone();
            assert_eq!(
                choice(exchanges.attempt(&route, &params).await, Some(299)),
                first
            );
            assert_eq!(effects(&subject), before);
            let granted = exchanges.attempt(&route, &params).await;
            assert_eq!(granted.0, FrameType::Response, "{}", granted.1);
            assert_eq!(granted.1["result"]["admission"]["id"], id);
            assert_eq!(
                granted.1["result"]["budget_hold"]["hold_id"],
                allowed["hold_id"]
            );
            assert_admitted(&subject, &id);
            exchanges.replay(&route, &params, &granted).await;

            let asked = calls(&owner);
            let [initial, repeated, allowed] = &asked[usize::from(mode != "admit")..] else {
                panic!("{mode}/{bearing}: {asked:?}");
            };
            assert_paid(initial, budget_id);
            assert!(initial["params"].get("hold_id").is_none(), "{initial}");
            if mode == "renew" {
                assert!(
                    initial["params"].get("strict_placement").is_none(),
                    "{initial}"
                );
                assert!(initial["params"].get("est_covers").is_none(), "{initial}");
            } else {
                assert_eq!(initial["params"]["strict_placement"], true, "{initial}");
            }
            same_question(initial, repeated);
            same_question(initial, allowed);
            cases.push(json!({"mode":mode,"caller_bearing":bearing,
                "exchanges":exchanges.0,"owner_calls":asked}));
        }
    }
    compare_recording("admit-fork-renew.golden.json", cases);
}

#[tokio::test]
async fn unsettled_replays_reassign_and_continue_after_physical_reopen() {
    let _deadline = RealVerdictDeadline::keep();
    let _clock = crate::InjectedClock::set(NOW);
    let mut cases = Vec::new();
    for form in FORMS {
        for wait_at_lookup in [true, false] {
            let _ids = striatum_store::replay::Inputs::new(NOW as i64).install();
            let (original, _) = setup(true, false).await;
            let old_route = opted_in(&original).await;
            let old_owner = Provider::script_tracking_bindings(
                &original.harness(),
                wait_answer_tests::capable(),
                vec![Reply::Now(no_hold())],
            )
            .await;
            let (first, mut params) = start(&old_route, form).await;
            assert!(first.get("budget_hold").is_none());
            assert_eq!(calls(&old_owner).len(), 1);
            assert!(records(&original).is_empty());

            let harness =
                spend_kit_tests::reopen_checkpoint(&original.harness(), "unsettled-replay");
            assert_ne!(harness.store_path(), original.harness().store_path());
            drop((old_owner, old_route, original));
            let (subject, _) = setup_with_harness(harness.clone(), true, false).await;
            harness.credentials().lock().unwrap().spending_tracker =
                crate::routing_v1::budget::Budget::restore(harness.store()).unwrap();
            let route = opted_in(&subject).await;
            let replies = if wait_at_lookup {
                vec![Reply::Now(wait(json!(1731))), Reply::Now(allow())]
            } else {
                vec![Reply::Now(allow()), Reply::Now(wait(json!(1731)))]
            };
            let owner = Provider::script_tracking_bindings(
                &harness,
                wait_answer_tests::capable(),
                replies
                    .into_iter()
                    .chain([Reply::Never, Reply::Now(allow())])
                    .collect(),
            )
            .await;

            let before = effects(&subject);
            let mut exchanges = Exchanges::default();
            let issued = choice(exchanges.attempt(&route, &params).await, Some(1731));
            let asked = calls(&owner);
            assert_eq!(asked.len(), if wait_at_lookup { 1 } else { 2 }, "{asked:?}");
            looks_for_hold(&asked[0]);
            assert_eq!(records(&subject).len(), usize::from(!wait_at_lookup));
            assert_eq!(effects(&subject), before);

            params["choice"] = issued.clone();
            assert_eq!(
                choice(exchanges.attempt(&route, &params).await, Some(1000)),
                issued
            );
            let asked = calls(&owner);
            assert_eq!(asked.len(), 3, "{asked:?}");
            if wait_at_lookup {
                looks_for_hold(&asked[1]);
                same_question(&asked[0], &asked[1]);
            }
            let recovered = records(&subject);
            assert_eq!(recovered.len(), 1);
            assert_eq!(recovered[0].run, (principal(), RUN.into()));
            assert_eq!(recovered[0].issuer, BUDGET_MODULE);
            assert_eq!(recovered[0].hold_id.as_deref(), Some(HOLD));
            assert!(!recovered[0].inherited);
            assert_eq!(effects(&subject), before);

            let granted = exchanges.attempt(&route, &params).await;
            assert_eq!(granted.0, FrameType::Response, "{}", granted.1);
            if form == Continue {
                assert_eq!(granted.1["result"]["kind"], "offer");
                assert_eq!(
                    effects(&subject).continuation_answers,
                    before.continuation_answers + 1
                );
            } else {
                assert_eq!(
                    granted.1["result"]["admission"]["id"],
                    params["admission_id"]
                );
                assert_admitted(&subject, params["admission_id"].as_str().unwrap());
            }
            exchanges.replay(&route, &params, &granted).await;
            assert_eq!(records(&subject), recovered);

            let asked = calls(&owner);
            assert_eq!(asked.len(), 4, "{asked:?}");
            let paid_at = if wait_at_lookup { 2 } else { 1 };
            let request_id = extension(form, &params, &asked[paid_at]["params"]);
            for call in &asked[paid_at..] {
                assert_paid(call, &request_id);
                checks_new_key(call, &first);
                assert_eq!(call["params"]["hold_id"], HOLD);
                assert!(call["params"].get("strict_placement").is_none(), "{call}");
                assert!(call["params"].get("est_covers").is_none(), "{call}");
                same_question(&asked[paid_at], call);
            }
            cases.push(
                json!({"form":format!("{form:?}"), "wait_at_lookup":wait_at_lookup,
                "exchanges":exchanges.0,"owner_calls_after_reopen":asked}),
            );
        }
    }
    compare_recording("recovery.golden.json", cases);
}
