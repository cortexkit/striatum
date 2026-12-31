use super::*;
use cortexkit_role_budget::{Kind, Limits, LIMITS_KNOWN_CAPABILITY};
use cortexkit_test_support::ScratchDir;
use std::future::{poll_fn, Future};
use std::task::Poll;
use striatum_store::{ModelSpendCatalog, ModelSpendLimits, ModelSpendState};

const A: &str = "fixture-budget-a";
const B: &str = "fixture-budget-b";

pub(in crate::routing_v1::budget) fn provider(module: &str, state: &str) -> Value {
    json!({"module_id":module, "state":state, "capabilities":{"provides":[CONTRACT,LIMITS_KNOWN_CAPABILITY]}})
}

pub(in crate::routing_v1::budget) async fn silent_consumer(
    scratch: &ScratchDir,
) -> (Arc<SubcConsumer>, tokio::net::TcpStream) {
    let path = scratch.path().join("connection.json");
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let key = [7_u8; 32];
    let daemon = [0_u8; 16];
    std::fs::write(&path, serde_json::to_vec(&json!({
        "schema":1,"endpoints":[{"host":"127.0.0.1","port":listener.local_addr().unwrap().port()}],
        "key":key.to_vec(),"daemon_id":daemon.to_vec(),"pid":std::process::id(),"daemon_ver":"0.40.0"
    })).unwrap()).unwrap();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o600)).unwrap();
    }
    let server = tokio::spawn(async move {
        let (mut stream, _) = listener.accept().await.unwrap();
        subc_transport::authenticate_server(&mut stream, &key, &daemon, "0.40.0", WARM_DEADLINE)
            .await
            .unwrap();
        stream
    });
    let consumer = Arc::new(
        SubcConsumer::connect(&path, Default::default())
            .await
            .unwrap(),
    );
    (consumer, server.await.unwrap())
}

#[tokio::test]
async fn first_step_run_is_not_sent_if_the_owner_drops_support_during_placement() {
    use cortexkit_role_budget::{
        PlacementRun, BUDGET_RUN_APPROVAL_CAPABILITY, BUDGET_RUN_APPROVAL_PLACEMENT_CAPABILITY,
    };

    let scratch = ScratchDir::new("budget-placement-run-capability");
    let (consumer, _stream) = silent_consumer(&scratch).await;
    let transport = Transport::default();
    transport.0.lock().unwrap().warming = true;
    let mut supported = provider(A, "running");
    supported["capabilities"]["provides"] = json!([
        CONTRACT,
        BUDGET_RUN_APPROVAL_CAPABILITY,
        BUDGET_RUN_APPROVAL_PLACEMENT_CAPABILITY,
    ]);
    transport.replace_catalog(&json!([supported]), Some(true), &consumer);
    let endpoint = transport.endpoint();
    assert!(endpoint.as_ref().unwrap().accepts_placement_run());

    let mut older = provider(A, "running");
    older["capabilities"]["provides"] = json!([CONTRACT]);
    transport.replace_catalog(&json!([older]), Some(true), &consumer);
    let mut request = VerdictRequest::new("fixture-placement", Kind::Model, 1);
    request.credential_id = Some("fixture-key".into());
    request.run = Some(PlacementRun::new("fixture-runner", "fixture-run"));
    let (_, reply, observation) = transport
        .verdict(
            endpoint,
            &request,
            &mut false,
            verdict_deadline(),
            false,
            None,
        )
        .await;
    assert!(reply.is_none());
    assert!(
        observation.question.is_none(),
        "a request naming the run was sent to an older owner"
    );
}

#[tokio::test]
async fn the_send_stamp_rejects_an_attempt_after_a_to_b_to_a() {
    let scratch = ScratchDir::new("budget-verdict-send-generation");
    let (consumer, _stream) = silent_consumer(&scratch).await;
    let transport = Transport::default();
    // Install a selector without starting a warm-up; the test only needs the
    // exact send context, not a responsive Spending Tracker.
    let select_a = || {
        let mut state = transport.0.lock().unwrap();
        state.consumer = Some(consumer.clone());
        state.owner = catalog_owner(&json!([provider(A, "running")]));
    };
    transport.replace_catalog(&json!([provider(A, "stopped")]), Some(true), &consumer);
    select_a();
    let (endpoint, generation) = transport.verdict_endpoint(true);
    assert!(generation.is_some());
    assert!(
        transport
            .send_context(endpoint.as_ref().unwrap(), generation, false, None, None)
            .unwrap()
            .declares_limits
    );

    transport.replace_catalog(&json!([provider(B, "stopped")]), Some(true), &consumer);
    transport.replace_catalog(&json!([provider(A, "stopped")]), Some(true), &consumer);
    select_a();
    assert!(transport
        .0
        .lock()
        .unwrap()
        .still_routes_to(endpoint.as_ref().unwrap()));
    assert!(
        transport
            .send_context(endpoint.as_ref().unwrap(), generation, false, None, None)
            .is_err(),
        "a preflight before owner replacement cannot authorize a later send"
    );
    let (owner, reply, observation) = transport
        .verdict(
            endpoint,
            &VerdictRequest::new("fixture-superseded-question", Kind::Model, 1),
            &mut false,
            verdict_deadline(),
            false,
            generation,
        )
        .await;
    assert!(owner.is_none() && reply.is_none());
    assert!(observation.superseded_before_send);
    assert!(observation.question.is_none());
}

#[tokio::test]
async fn an_obsolete_endpoint_is_not_sent_a_verdict_at_the_same_generation() {
    let scratch = ScratchDir::new("budget-verdict-send-endpoint");
    let (consumer, _stream) = silent_consumer(&scratch).await;
    let transport = Transport::default();
    // The test observes the verdict send, not the independent warm-up calls.
    transport.0.lock().unwrap().warming = true;
    transport.replace_catalog(&json!([provider(A, "running")]), Some(true), &consumer);
    let (endpoint, generation) = transport.verdict_endpoint(true);
    assert_eq!(endpoint.as_ref().unwrap().module(), A);
    assert!(generation.is_some());

    transport.replace_catalog(
        &json!([provider(A, "stopped"), provider(B, "running")]),
        Some(true),
        &consumer,
    );
    let (replacement, current_generation) = transport.verdict_endpoint(true);
    assert_eq!(replacement.unwrap().module(), B);
    assert_eq!(current_generation, generation, "A is still installed");
    let legacy = transport
        .send_context(endpoint.as_ref().unwrap(), None, false, None, None)
        .unwrap();
    assert!(
        !legacy.declares_limits,
        "legacy routing keeps its old send behavior"
    );

    let request = VerdictRequest::new("fixture-obsolete-endpoint", Kind::Model, 1);
    let mut unpriced = false;
    let attempt = transport.verdict(
        endpoint,
        &request,
        &mut unpriced,
        verdict_deadline(),
        false,
        generation,
    );
    tokio::pin!(attempt);
    let Poll::Ready((owner, reply, observation)) =
        poll_fn(|cx| Poll::Ready(attempt.as_mut().poll(cx))).await
    else {
        panic!("the obsolete endpoint reached the SDK instead of being rejected before send");
    };
    assert!(owner.is_none() && reply.is_none());
    assert!(observation.superseded_before_send);
    assert!(observation.question.is_none());
}

#[tokio::test]
async fn spending_tests_default_to_a_hang_watchdog() {
    use crate::test_thread_state::RealVerdictDeadline;

    let (before, started) = tokio::sync::oneshot::channel();
    let (resume, opted_in) = tokio::sync::oneshot::channel();
    let (after, switched) = tokio::sync::oneshot::channel();
    let handler = crate::run_route_handler_off_async_workers(async move {
        before.send(reply_timeout()).unwrap();
        opted_in.await.unwrap();
        after.send(reply_timeout()).unwrap();
        Ok(())
    });
    let (result, ()) = tokio::join!(handler, async {
        assert_eq!(started.await.unwrap(), Duration::from_secs(30));
        let _deadline = RealVerdictDeadline::keep();
        resume.send(()).unwrap();
        assert_eq!(switched.await.unwrap(), DEADLINE);
    });
    result.unwrap();
    assert_eq!(reply_timeout(), Duration::from_secs(30));
}

#[tokio::test(start_paused = true)]
async fn a_save_can_exhaust_a_verdict_window_but_not_its_settings_restart() {
    let _deadline = crate::test_thread_state::RealVerdictDeadline::keep();
    let mut attempt = VerdictWindow::start();
    let deadline = attempt.deadline;
    let before = Observation {
        unavailable: Some("timed_out".into()),
        ..Observation::default()
    };
    assert!(!attempt.failed_after_save(&before));

    let committed = attempt
        .save(async {
            tokio::time::advance(DEADLINE + Duration::from_millis(1)).await;
            true
        })
        .await;
    assert!(committed);
    assert_eq!(deadline, attempt.deadline);
    assert!(Instant::now() > deadline);
    let unsent = Observation {
        unavailable: Some("timed_out".into()),
        ..Observation::default()
    };
    assert!(
        attempt.failed_after_save(&unsent),
        "the unsent question was not owner silence"
    );

    let spend = ModelSpend::default();
    let mut sent = Observation {
        question: Some(SentQuestion {
            stamp: spend.question(false),
            ask: VerdictAsk::Priced(VerdictRequest::new("after-save", Kind::Model, 1)),
        }),
        unavailable: Some("timed_out".into()),
        ..Observation::default()
    };
    assert!(attempt.failed_after_save(&sent));
    assert!(
        sent.question.is_some(),
        "a timeout must retain the send evidence"
    );
    sent.unavailable = Some("unreadable_answer".into());
    assert!(!attempt.failed_after_save(&sent));

    let restarted = VerdictWindow::start();
    assert_eq!(restarted.deadline, Instant::now() + DEADLINE);
    assert!(!restarted.failed_after_save(&unsent));
}

#[tokio::test(start_paused = true)]
async fn final_tightening_wait_uses_the_original_attempt_deadline() {
    let _deadline = crate::test_thread_state::RealVerdictDeadline::keep();
    let initial = ModelSpendState {
        catalog: Some(ModelSpendCatalog::LimitsKnown),
        owner_module_id: Some(A.into()),
        limits: ModelSpendLimits::None,
        multiple_owners: false,
    };
    let (release, stalled) = tokio::sync::oneshot::channel();
    let stalled = Mutex::new(Some(stalled));
    let saving = Arc::new(tokio::sync::Notify::new());
    let spend = ModelSpend::with_checkpoint_for_test(initial, {
        let saving = saving.clone();
        move |_| {
            let stalled = stalled.lock().unwrap().take().unwrap();
            saving.notify_one();
            let _ = stalled.blocking_recv();
            true
        }
    });
    let deadline = verdict_deadline();
    let question = spend.question(true);
    tokio::time::advance(Duration::from_millis(200)).await;
    let mut observation = Observation {
        learning: spend.learn(A, question, &Verdict::allow(), Some(Limits::Set)),
        ..Observation::default()
    };
    saving.notified().await;
    let wait = observation.wait_for_final_save(deadline);
    tokio::pin!(wait);
    assert!(poll_fn(|cx| Poll::Ready(wait.as_mut().poll(cx)))
        .await
        .is_pending());
    tokio::time::advance(Duration::from_millis(101)).await;
    assert!(poll_fn(|cx| Poll::Ready(wait.as_mut().poll(cx)))
        .await
        .is_ready());
    release.send(()).unwrap();
}
