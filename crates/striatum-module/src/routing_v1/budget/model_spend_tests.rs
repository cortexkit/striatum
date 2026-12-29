use super::*;
use cortexkit_test_support::ScratchDir;
use serde_json::json;

const A: &str = "fixture-budget-a";
const B: &str = "fixture-budget-b";

fn provider(module: &str, state: &str) -> Value {
    json!({"module_id":module, "state":state, "capabilities":{"provides":[LIMITS_KNOWN_CAPABILITY]}})
}

fn confirmed_none() -> ModelSpendState {
    ModelSpendState {
        catalog: Some(ModelSpendCatalog::LimitsKnown),
        owner_module_id: Some(A.into()),
        limits: ModelSpendLimits::None,
        multiple_owners: false,
    }
}

fn allow(spend: &ModelSpend, module: &str, question: Question, word: Limits) -> Learning {
    spend.learn(module, question, &allow_without_hold(), Some(word))
}

fn wanted(spend: &ModelSpend) -> ModelSpendState {
    spend.facts.lock().unwrap().wanted.clone()
}

#[test]
fn owner_catalog_uses_enabled_original_rows_and_only_startup_states_are_uncertain() {
    for (state, enabled, capable, complete, expected) in [
        (
            "stopped",
            true,
            true,
            Some(false),
            Some(ModelSpendCatalog::LimitsKnown),
        ),
        (
            "stopped",
            true,
            true,
            None,
            Some(ModelSpendCatalog::LimitsKnown),
        ),
        (
            "failed",
            true,
            true,
            Some(true),
            Some(ModelSpendCatalog::LimitsKnown),
        ),
        (
            "starting",
            true,
            true,
            Some(false),
            Some(ModelSpendCatalog::LimitsKnown),
        ),
        (
            "restarting",
            true,
            true,
            Some(true),
            Some(ModelSpendCatalog::LimitsKnown),
        ),
        (
            "stopped",
            false,
            true,
            Some(true),
            Some(ModelSpendCatalog::CompleteWithoutProvider),
        ),
        ("starting", true, false, Some(true), None),
        ("restarting", true, false, Some(true), None),
        (
            "starting",
            false,
            false,
            Some(true),
            Some(ModelSpendCatalog::CompleteWithoutProvider),
        ),
        (
            "stopped",
            true,
            false,
            Some(true),
            Some(ModelSpendCatalog::CompleteWithoutProvider),
        ),
        (
            "failed",
            true,
            false,
            Some(true),
            Some(ModelSpendCatalog::CompleteWithoutProvider),
        ),
        (
            "disabled",
            false,
            false,
            Some(true),
            Some(ModelSpendCatalog::CompleteWithoutProvider),
        ),
        (
            "running",
            true,
            false,
            Some(true),
            Some(ModelSpendCatalog::CompleteWithoutProvider),
        ),
        ("failed", true, false, Some(false), None),
        (
            "starting",
            true,
            false,
            None,
            Some(ModelSpendCatalog::Legacy),
        ),
        (
            "stopped",
            false,
            true,
            None,
            Some(ModelSpendCatalog::Legacy),
        ),
    ] {
        let mut row = if capable {
            provider(A, state)
        } else {
            json!({"module_id":A, "state":state})
        };
        if !enabled {
            row["configured_enabled"] = json!(false);
        }
        let spend = ModelSpend::default();
        spend.observe_catalog(&json!([row]), complete);
        assert_eq!(
            wanted(&spend).catalog,
            expected,
            "{state}, {enabled}, {capable}, {complete:?}"
        );
        assert_eq!(
            spend.may_go_on(),
            matches!(
                expected,
                Some(ModelSpendCatalog::Legacy | ModelSpendCatalog::CompleteWithoutProvider)
            )
        );
    }
    let spend = ModelSpend::default();
    spend.retry_save();
    assert!(
        !spend.may_go_on(),
        "no catalog answer is not a legacy catalog answer"
    );
    spend.observe_catalog(
        &json!([{"module_id":A,"state":"restarting","capabilities":{"provides":[]}}]),
        Some(true),
    );
    assert_eq!(
        wanted(&spend).catalog,
        Some(ModelSpendCatalog::CompleteWithoutProvider)
    );
}

#[test]
fn owner_identity_survives_legacy_and_updates_but_not_removal_or_replacement() {
    let spend = ModelSpend::new(confirmed_none(), None);
    let initial = spend.generation();
    let old = spend.question(true);
    let mut updated = provider(A, "restarting");
    updated["version"] = json!("0.12.0");
    updated["capabilities"]["provides"] = json!([LIMITS_KNOWN_CAPABILITY, "fixture-extra/v1"]);
    spend.observe_catalog(&json!([updated]), Some(true));
    spend.observe_catalog(&json!([]), None);
    assert_eq!(wanted(&spend).limits, ModelSpendLimits::None);
    assert!(spend.may_go_on());
    spend.retry_save();
    spend.observe_catalog(&json!([provider(A, "running")]), None);
    assert_eq!(wanted(&spend), confirmed_none());
    assert_eq!(spend.generation(), initial);

    spend.observe_catalog(&json!([provider(B, "running")]), Some(true));
    spend.observe_catalog(&json!([provider(A, "running")]), Some(true));
    assert_eq!(spend.generation(), initial + 2);
    assert!(allow(&spend, A, old, Limits::None).superseded);
    assert_eq!(wanted(&spend).limits, ModelSpendLimits::Unknown);
    assert!(!spend.may_go_on());
    assert!(allow(&spend, A, old, Limits::Set).superseded);
    assert_eq!(wanted(&spend).limits, ModelSpendLimits::Set);

    for gone in [
        json!([]),
        json!([{"module_id":A,"state":"stopped","configured_enabled":false,"capabilities":{"provides":[LIMITS_KNOWN_CAPABILITY]}}]),
        json!([{"module_id":A,"state":"running","capabilities":{"provides":["fixture-extra/v1"]}}]),
    ] {
        allow(&spend, A, spend.question(true), Limits::None);
        let installed = spend.generation();
        spend.observe_catalog(&gone, Some(true));
        assert!(spend.may_go_on());
        assert_eq!(wanted(&spend).owner_module_id, None);
        assert_eq!(spend.generation(), installed + 1);
        spend.observe_catalog(&json!([provider(A, "running")]), Some(true));
        assert!(!spend.may_go_on());
        assert_eq!(wanted(&spend).limits, ModelSpendLimits::Unknown);
    }
}

#[test]
fn multiple_owners_keep_the_word_masked_until_a_complete_singleton() {
    for rows in [
        json!([provider(A, "running"), provider(B, "stopped")]),
        json!([provider(B, "stopped"), provider(A, "running")]),
    ] {
        let spend = ModelSpend::new(confirmed_none(), None);
        spend.observe_catalog(&rows, Some(true));
        let generation = spend.generation();
        assert!(!spend.may_go_on());
        assert_eq!(wanted(&spend).limits, ModelSpendLimits::None);
        allow(&spend, B, spend.question(true), Limits::None);
        assert_eq!(wanted(&spend).owner_module_id.as_deref(), Some(B));
        assert_eq!(spend.generation(), generation + 1);
        assert_eq!(wanted(&spend).limits, ModelSpendLimits::None);
        spend.observe_catalog(&json!([provider(B, "running")]), Some(false));
        assert!(!spend.may_go_on());
        spend.observe_catalog(&json!([provider(B, "running")]), Some(true));
        assert!(spend.may_go_on());
    }
}

#[test]
fn narrowing_a_complete_list_invalidates_the_excluded_owners_allow() {
    assert_narrowing_rejects_late_none(
        &json!([provider(B, "running"), provider(A, "stopped")]),
        Some(true),
    );
}

#[test]
fn narrowing_after_a_partial_sighting_invalidates_the_excluded_owners_allow() {
    assert_narrowing_rejects_late_none(&json!([provider(B, "running")]), Some(false));
}

fn assert_narrowing_rejects_late_none(ambiguous: &Value, complete: Option<bool>) {
    let mut initial = confirmed_none();
    initial.limits = ModelSpendLimits::Set;
    let spend = ModelSpend::new(initial, None);
    spend.observe_catalog(ambiguous, complete);
    assert!(wanted(&spend).multiple_owners);
    let outstanding = spend.question(true);

    spend.observe_catalog(&json!([provider(A, "running")]), Some(true));
    assert!(!wanted(&spend).multiple_owners);
    let late = allow(&spend, B, outstanding, Limits::None);
    assert!(
        !spend.may_go_on(),
        "B's late none must not override A's set"
    );
    assert_eq!(wanted(&spend).owner_module_id.as_deref(), Some(A));
    assert_eq!(wanted(&spend).limits, ModelSpendLimits::Set);
    assert!(late.superseded);
    assert_eq!(late.accepted_generation, None);
}

#[test]
fn superseded_answer_can_still_tighten_the_tracked_owners_limits() {
    let spend = ModelSpend::new(confirmed_none(), None);
    spend.observe_catalog(
        &json!([provider(A, "running"), provider(B, "stopped")]),
        Some(true),
    );
    let outstanding = spend.question(true);
    spend.observe_catalog(&json!([provider(A, "running")]), Some(true));
    assert!(spend.may_go_on());
    let newer = spend.question(true);

    let late = allow(&spend, A, outstanding, Limits::Set);
    assert!(
        late.superseded,
        "narrowing supersedes even A's outstanding permission"
    );
    assert_eq!(late.accepted_generation, None);
    assert!(!spend.may_go_on());
    assert_eq!(wanted(&spend).limits, ModelSpendLimits::Set);
    allow(&spend, A, newer, Limits::None);
    assert!(
        !spend.may_go_on(),
        "the superseded set must still block an older none"
    );
}

#[test]
fn repeated_set_blocks_every_older_none_even_when_the_fact_does_not_change() {
    let spend = ModelSpend::new(confirmed_none(), None);
    allow(&spend, A, spend.question(true), Limits::Set);
    let old = spend.question(true);
    let newer = spend.question(true);
    let same_fact = allow(&spend, A, newer, Limits::Set);
    assert!(same_fact.save.is_none());
    allow(&spend, A, old, Limits::None);
    assert_eq!(wanted(&spend).limits, ModelSpendLimits::Set);
    assert!(!spend.may_go_on());
    allow(&spend, A, spend.question(true), Limits::None);
    assert!(spend.may_go_on());
}

#[test]
fn wait_tightens_only_the_owners_word_and_blocks_an_older_none() {
    let spend = ModelSpend::new(confirmed_none(), None);
    let old = spend.question(true);
    let wait = Verdict::wait(1731);
    let deferred = spend.learn(A, spend.question(false), &wait, None);
    assert!(deferred.tightening);
    assert!(!spend.may_go_on());
    allow(&spend, A, old, Limits::None);
    assert_eq!(wanted(&spend).limits, ModelSpendLimits::Set);

    let outstanding = spend.question(true);
    spend.observe_catalog(&json!([provider(B, "running")]), Some(true));
    allow(&spend, B, spend.question(true), Limits::None);
    assert!(spend.may_go_on());
    let late = spend.learn(A, outstanding, &wait, None);
    assert!(late.superseded);
    assert_eq!(wanted(&spend).owner_module_id.as_deref(), Some(B));
    assert_eq!(wanted(&spend).limits, ModelSpendLimits::None);
    assert!(spend.may_go_on());
}

#[test]
fn partial_sightings_cannot_unmask_another_owner_even_after_reopen() {
    let scratch = ScratchDir::new("model-spend-owner-checkpoint");
    let descriptor = striatum_store::dev_descriptor(
        "striatum",
        scratch.path().join("store.db").to_string_lossy(),
    );
    let runtime = || {
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap()
    };
    let store = Arc::new(SqliteRouteStateStore::open(&descriptor).unwrap());
    store.put_model_spend_state(&confirmed_none()).unwrap();
    runtime().block_on(async {
        let spend = ModelSpend::restored(store.model_spend_state().unwrap(), Arc::clone(&store));
        spend.observe_catalog(&json!([provider(B, "running")]), Some(false));
        spend.observe_catalog(&json!([provider(A, "running")]), Some(false));
        if let Some(ticket) = allow(&spend, A, spend.question(false), Limits::None).save {
            ticket.settled().await;
        }
        assert_eq!(wanted(&spend).owner_module_id.as_deref(), Some(A));
        assert!(!spend.may_go_on());
    });
    drop(store);

    let store = Arc::new(SqliteRouteStateStore::open(&descriptor).unwrap());
    runtime().block_on(async {
        let spend = ModelSpend::restored(store.model_spend_state().unwrap(), Arc::clone(&store));
        spend.retry_save();
        assert!(!spend.may_go_on());
        spend.observe_catalog(&json!([provider(B, "running")]), Some(true));
        assert_eq!(wanted(&spend).owner_module_id.as_deref(), Some(B));
        assert_eq!(wanted(&spend).limits, ModelSpendLimits::Unknown);
        if let Some(ticket) = allow(&spend, B, spend.question(false), Limits::None).save {
            ticket.settled().await;
        }
        assert_eq!(store.model_spend_state().unwrap(), wanted(&spend));
    });
}

#[tokio::test]
async fn later_set_supersedes_stalled_none_without_another_request() {
    let mut initial = confirmed_none();
    initial.limits = ModelSpendLimits::Set;
    let (release, stalled) = tokio::sync::oneshot::channel();
    let stalled = Mutex::new(Some(stalled));
    let writes = Arc::new(Mutex::new(Vec::new()));
    let announced = Arc::new(tokio::sync::Notify::new());
    let spend = ModelSpend::new(
        initial,
        Some(Arc::new({
            let writes = Arc::clone(&writes);
            let announced = Arc::clone(&announced);
            move |record| {
                writes.lock().unwrap().push(record.limits);
                if let Some(stalled) = stalled.lock().unwrap().take() {
                    announced.notify_one();
                    let _ = stalled.blocking_recv();
                }
                true
            }
        })),
    );
    let none = allow(&spend, A, spend.question(true), Limits::None);
    announced.notified().await;
    assert!(
        !spend.may_go_on(),
        "a pending none must not relax the confirmed set"
    );
    let newer = allow(&spend, A, spend.question(true), Limits::Set);
    assert!(!spend.may_go_on());
    drop(none);
    release.send(()).unwrap();
    newer.save.unwrap().settled().await;
    assert_eq!(
        *writes.lock().unwrap(),
        [ModelSpendLimits::None, ModelSpendLimits::Set]
    );
    assert!(!spend.may_go_on());
}

#[tokio::test]
async fn readable_reply_retries_a_failed_save_of_the_same_word() {
    let writes = Arc::new(Mutex::new(Vec::new()));
    let spend = ModelSpend::new(
        confirmed_none(),
        Some(Arc::new({
            let writes = Arc::clone(&writes);
            move |record| {
                let mut writes = writes.lock().unwrap();
                writes.push(record.limits);
                writes.len() > 1
            }
        })),
    );
    let first = allow(&spend, A, spend.question(true), Limits::Set);
    assert!(first.tightening);
    assert!(!spend.may_go_on());
    first.save.unwrap().settled().await;
    assert_eq!(
        spend.facts.lock().unwrap().confirmed.limits,
        ModelSpendLimits::None
    );
    let second = allow(&spend, A, spend.question(true), Limits::Set);
    second.save.unwrap().settled().await;
    assert_eq!(
        spend.facts.lock().unwrap().confirmed.limits,
        ModelSpendLimits::Set
    );
    assert!(allow(&spend, A, spend.question(true), Limits::Set)
        .save
        .is_none());
    assert_eq!(
        *writes.lock().unwrap(),
        [ModelSpendLimits::Set, ModelSpendLimits::Set]
    );
}

#[test]
fn repeated_set_after_a_real_checkpoint_failure_is_restrictive_after_reopen() {
    let scratch = ScratchDir::new("model-spend-failed-checkpoint");
    let path = scratch.path().join("store.db");
    let descriptor = striatum_store::dev_descriptor("striatum", path.to_string_lossy());
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let store = Arc::new(SqliteRouteStateStore::open(&descriptor).unwrap());
    store.put_model_spend_state(&confirmed_none()).unwrap();
    let fault = rusqlite::Connection::open(path).unwrap();
    fault
        .execute_batch(
            "CREATE TRIGGER fail_spend_checkpoint BEFORE UPDATE ON model_spend_state
             BEGIN SELECT RAISE(ABORT, 'fixture checkpoint failure'); END;",
        )
        .unwrap();
    let spend = ModelSpend::restored(store.model_spend_state().unwrap(), Arc::clone(&store));
    runtime.block_on(async {
        allow(&spend, A, spend.question(true), Limits::Set)
            .save
            .unwrap()
            .settled()
            .await;
    });
    assert_eq!(store.model_spend_state().unwrap(), confirmed_none());
    assert!(!spend.may_go_on());
    fault
        .execute_batch("DROP TRIGGER fail_spend_checkpoint")
        .unwrap();
    runtime.block_on(async {
        allow(&spend, A, spend.question(true), Limits::Set)
            .save
            .unwrap()
            .settled()
            .await;
    });
    drop(runtime);
    drop(fault);
    drop(spend);
    drop(store);

    let store = Arc::new(SqliteRouteStateStore::open(&descriptor).unwrap());
    let record = store.model_spend_state().unwrap();
    assert_eq!(record.limits, ModelSpendLimits::Set);
    assert!(!ModelSpend::restored(record, store).may_go_on());
}

#[test]
fn cancelled_relaxation_is_overwritten_on_disk_without_another_request() {
    let scratch = ScratchDir::new("model-spend-cancelled-relaxation");
    let descriptor = striatum_store::dev_descriptor(
        "striatum",
        scratch.path().join("store.db").to_string_lossy(),
    );
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let store = Arc::new(SqliteRouteStateStore::open(&descriptor).unwrap());
    let mut initial = confirmed_none();
    initial.limits = ModelSpendLimits::Set;
    store.put_model_spend_state(&initial).unwrap();
    let (release, stalled) = tokio::sync::oneshot::channel();
    let parked = Mutex::new(Some(stalled));
    let announced = Arc::new(tokio::sync::Notify::new());
    let writes = Arc::new(Mutex::new(Vec::new()));
    let spend = ModelSpend::new(
        initial,
        Some(Arc::new({
            let (store, announced, writes) = (store.clone(), announced.clone(), writes.clone());
            move |record| {
                if let Some(stalled) = parked.lock().unwrap().take() {
                    announced.notify_one();
                    let _ = stalled.blocking_recv();
                }
                store.put_model_spend_state(record).unwrap();
                writes.lock().unwrap().push(record.limits);
                true
            }
        })),
    );
    runtime.block_on(async {
        let older = tokio::spawn({
            let spend = spend.clone();
            async move {
                let _reply = allow(&spend, A, spend.question(true), Limits::None);
                std::future::pending::<()>().await;
            }
        });
        announced.notified().await;
        assert!(!spend.may_go_on());
        let tightening = allow(&spend, A, spend.question(true), Limits::Set);
        older.abort();
        assert!(older.await.unwrap_err().is_cancelled());
        release.send(()).unwrap();
        tightening.save.unwrap().settled().await;
        assert!(!spend.may_go_on());
    });
    // Both values really reached SQLite in order, even after the first requester left.
    assert_eq!(
        *writes.lock().unwrap(),
        [ModelSpendLimits::None, ModelSpendLimits::Set]
    );
    drop(runtime);
    drop(spend);
    drop(store);
    let store = Arc::new(SqliteRouteStateStore::open(&descriptor).unwrap());
    let record = store.model_spend_state().unwrap();
    assert_eq!(record.limits, ModelSpendLimits::Set);
    assert!(!ModelSpend::restored(record, store).may_go_on());
}
