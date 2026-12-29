use super::*;
use cortexkit_role_routing::SPENDING_UNSETTLED_CONSUMER;
use cortexkit_role_routing_conformance::{SpendCheckEffects, SpendingQuestion};
use striatum_store::{ModelSpendCatalog, ModelSpendLimits, ModelSpendState};

pub(in super::super) const OWNER: &str = BUDGET_MODULE;

#[derive(Default)]
pub(in super::super) struct Fixture {
    catalog: Mutex<Option<Catalog>>,
    owner: tokio::sync::Mutex<Option<(Provider, Arc<cortexkit_test_support::ScratchDir>)>>,
    response: Arc<Mutex<SpendResponse>>,
    questions: Arc<Mutex<Vec<SpendingQuestion>>>,
}

#[derive(Clone, Copy, Default)]
enum SpendResponse {
    #[default]
    Allow,
    DenyExtension,
    Unanswered,
}

impl Fixture {
    pub(in super::super) fn remember_catalog(&self, catalog: &Catalog) {
        *self.catalog.lock().unwrap() = Some(catalog.clone());
    }

    pub(in super::super) fn catalog(&self) -> Option<Catalog> {
        self.catalog.lock().unwrap().clone()
    }

    pub(in super::super) async fn has_owner(&self) -> bool {
        self.owner.lock().await.is_some()
    }

    pub(in super::super) async fn start_owner(&self, harness: &Harness) -> Result<(), String> {
        let mut slot = self.owner.lock().await;
        if slot.is_some() {
            return Ok(());
        }
        // Start with an already learned rule, so the first unanswered
        // admission tests a known rule rather than a cold catalog.
        let store = Arc::clone(harness.store());
        let budget = tokio::task::spawn_blocking(move || {
            store.put_model_spend_state(&ModelSpendState {
                catalog: Some(ModelSpendCatalog::LimitsKnown),
                owner_module_id: Some(BUDGET_MODULE.into()),
                limits: ModelSpendLimits::Set,
                multiple_owners: false,
            })?;
            crate::routing_v1::budget::Budget::restore(&store)
        })
        .await
        .map_err(|error| error.to_string())?
        .map_err(|error| error.to_string())?;
        harness.credentials().lock().unwrap().spending_tracker = budget;

        let response = self.response.clone();
        let questions = self.questions.clone();
        let owner = Provider::script_tracking_bindings(
            harness,
            wait_answer_tests::capable(),
            vec![Reply::Repeat(Arc::new(move |call, capabilities| {
                assert_eq!(call["method"], "budget.verdict", "{call}");
                let params = &call["params"];
                let key = params["credential_id"]
                    .as_str()
                    .expect("budget question key");
                let accepts_wait = capabilities.as_array().is_some_and(|words| {
                    words.iter().any(|word| word == SPENDING_UNSETTLED_CONSUMER)
                });
                questions
                    .lock()
                    .unwrap()
                    .push(SpendingQuestion::new(key, accepts_wait));
                let extension = params.get("hold_id").is_some();
                if extension {
                    assert_eq!(params["hold_id"], HOLD, "{call}");
                }
                match *response.lock().unwrap() {
                    SpendResponse::Unanswered => Reply::Never,
                    SpendResponse::DenyExtension if extension => {
                        Reply::Now(json!({"decision":"refuse", "limit":limit(), "limits":"set"}))
                    }
                    _ => {
                        let mut held = allow();
                        held["limits"] = json!("set");
                        Reply::Now(held)
                    }
                }
            }))],
        )
        .await;
        // The daemon's connection file must outlive a restarted router.
        *slot = Some((owner, harness._scratch.clone()));
        Ok(())
    }

    pub(in super::super) async fn reconnect_owner(&self, harness: &Harness) -> Result<(), String> {
        let slot = self.owner.lock().await;
        let Some((owner, _)) = slot.as_ref() else {
            return Ok(());
        };
        let store = Arc::clone(harness.store());
        let budget =
            tokio::task::spawn_blocking(move || crate::routing_v1::budget::Budget::restore(&store))
                .await
                .map_err(|error| error.to_string())?
                .map_err(|error| error.to_string())?;
        budget.replace_catalog(&wait_answer_tests::capable(), &owner.consumer);
        harness.credentials().lock().unwrap().spending_tracker = budget;
        Ok(())
    }

    pub(in super::super) async fn set_away(&self, away: bool) -> bool {
        if !self.has_owner().await {
            return false;
        }
        // Keep the owner discoverable so the unanswered question reaches it.
        *self.response.lock().unwrap() = if away {
            SpendResponse::Unanswered
        } else {
            SpendResponse::Allow
        };
        true
    }

    pub(in super::super) async fn set_denial(&self, deny: bool) -> bool {
        if !self.has_owner().await {
            return false;
        }
        *self.response.lock().unwrap() = if deny {
            SpendResponse::DenyExtension
        } else {
            SpendResponse::Allow
        };
        true
    }

    pub(in super::super) async fn questions(&self) -> Option<Vec<SpendingQuestion>> {
        self.has_owner()
            .await
            .then(|| self.questions.lock().unwrap().clone())
    }
}

pub(in super::super) fn effects(harness: &Harness) -> Result<SpendCheckEffects, String> {
    harness
        .store()
        .with_reader_for_test(|conn| {
            conn.query_row(
                "SELECT (SELECT count(*) FROM model_route_decisions),
                        (SELECT count(*) FROM account_admission)
                          + (SELECT count(*) FROM account_continue WHERE reservation_id IS NOT NULL)
                          + (SELECT count(*) FROM pool_key_lease),
                        (SELECT count(*) FROM routing_v1_admission),
                        (SELECT count(*) FROM account_continue)",
                [],
                |row| {
                    Ok(SpendCheckEffects::new(
                        row.get::<_, u32>(0)? as usize,
                        row.get::<_, u32>(1)? as usize,
                        row.get::<_, u32>(2)? as usize,
                        row.get::<_, u32>(3)? as usize,
                    ))
                },
            )
        })
        .map_err(|error| error.to_string())
}

pub(in super::super) fn reopen_checkpoint(harness: &Harness, label: &str) -> Arc<Harness> {
    let snapshots = copy_checkpoint(harness, label);
    Harness::from_template(label, &snapshots.path().join("store.db"))
}

pub(in super::super) fn copy_checkpoint(
    harness: &Harness,
    label: &str,
) -> cortexkit_test_support::ScratchDir {
    let snapshots = cortexkit_test_support::ScratchDir::new(label);
    let state = harness.store_path();
    // Include commits still in SQLite's write-ahead log even while the old
    // harness has a reader or a fixture worker holding the writer open.
    for (source, name) in [
        (state.clone(), "store.db"),
        (state.with_file_name("history.db"), "history.db"),
    ] {
        rusqlite::Connection::open(source)
            .unwrap()
            .execute(
                "VACUUM INTO ?1",
                [snapshots.path().join(name).to_str().unwrap()],
            )
            .unwrap();
    }
    let state = snapshots.path().join("store.db");
    // The test reinstalls fixture-specific model families after reopening.
    // Store startup only recognizes names in the shipped catalog.
    rusqlite::Connection::open(&state)
        .unwrap()
        .execute(
            "UPDATE model_facts SET family=NULL WHERE provider_id LIKE 'example-%'",
            [],
        )
        .unwrap();
    snapshots
}

pub(in super::super) async fn restored_empty_waits(harness: Arc<Harness>) {
    let (subject, legacy) = setup_with_harness(harness.clone(), true, false).await;
    assert_eq!(
        harness.store().model_spend_state().unwrap(),
        ModelSpendState::default()
    );
    let budget = crate::routing_v1::budget::Budget::restore(harness.store()).unwrap();
    harness.credentials().lock().unwrap().spending_tracker = budget.clone();
    let mut stopped = wait_answer_tests::capable();
    stopped[0]["state"] = json!("stopped");
    let owner = Provider::script_tracking_bindings(&harness, stopped.clone(), vec![]).await;
    budget.observe_catalog(&stopped, Some(true), &owner.consumer);

    let opted = wait_answer_tests::opted_in(&subject, true).await;
    let params = request("fixture-post-restore-paid");
    let before = effects(&harness).unwrap();
    wait_answer_tests::assert_wait(opted.call("route.account_for", &params).await);
    assert_eq!(effects(&harness).unwrap(), before);
    let (ty, answer) = legacy.call("route.account_for", &params).await;
    assert_eq!(ty, FrameType::Response, "{answer}");
    assert!(answer["result"].get("budget_hold").is_none());
    assert!(owner.calls.lock().unwrap().is_empty());
}
