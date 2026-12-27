use super::*;
use cortexkit_role_budget::{Kind, Limits, LIMITS_KNOWN_CAPABILITY};
use cortexkit_test_support::ScratchDir;
use std::future::{poll_fn, Future};
use std::task::Poll;
use striatum_store::{ModelSpendCatalog, ModelSpendLimits, ModelSpendState};

const A: &str = "fixture-budget-a";
const B: &str = "fixture-budget-b";

fn provider(module: &str, state: &str) -> Value {
    json!({"module_id":module, "state":state, "capabilities":{"provides":[CONTRACT,LIMITS_KNOWN_CAPABILITY]}})
}

#[tokio::test]
async fn the_send_stamp_rejects_an_attempt_after_a_to_b_to_a() {
    let scratch = ScratchDir::new("budget-verdict-send-generation");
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
    let _stream = server.await.unwrap();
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
            .send_context(endpoint.as_ref().unwrap(), generation)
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
            .send_context(endpoint.as_ref().unwrap(), generation)
            .is_none(),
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

#[tokio::test(start_paused = true)]
async fn final_tightening_wait_uses_the_original_attempt_deadline() {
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
