use super::*;
use cortexkit_role_budget::SPENDING_UNSETTLED_CONSUMER;
use cortexkit_role_routing_conformance::{SpendCheckEffects, SpendingQuestion};
use std::collections::BTreeSet;
use striatum_store::{ModelSpendCatalog, ModelSpendLimits, ModelSpendState};

#[path = "key_search_kit_tests.rs"]
mod key_search_kit_tests;
pub(in super::super) use key_search_kit_tests::configure_key_search;

pub(in super::super) const OWNER: &str = BUDGET_MODULE;
type Connection = (crate::routing_v1::budget::Budget, Option<PathBuf>);

#[derive(Default)]
pub(in super::super) struct Fixture {
    catalog: Mutex<Option<Catalog>>,
    owner: tokio::sync::Mutex<Option<(Provider, Arc<cortexkit_test_support::ScratchDir>)>>,
    verdicts: Arc<Mutex<Verdicts>>,
}

#[derive(Default)]
struct Verdicts {
    outage_deadline: Option<RealVerdictDeadline>,
    deny_extension: bool,
    issued_holds: BTreeSet<String>,
    delay: Option<i64>,
    questions: Vec<SpendingQuestion>,
    last_allowed_hold: Option<Value>,
    expected_extension: Option<Value>,
    key_search: Option<key_search_kit_tests::SearchBudget>,
}

impl Verdicts {
    fn answer(&mut self, call: &Value, capabilities: &Value) -> Option<Value> {
        if let Some(search) = &mut self.key_search {
            return search.answer(call);
        }
        assert_eq!(call["method"], "budget.verdict", "{call}");
        let ask = &call["params"];
        let accepts_wait = capabilities
            .as_array()
            .unwrap()
            .iter()
            .any(|word| word == SPENDING_UNSETTLED_CONSUMER);
        self.questions.push(SpendingQuestion::new(
            // A run-hold lookup has no credential. The kit's observation
            // type uses a string even for questions without one.
            ask["credential_id"].as_str().unwrap_or_default(),
            accepts_wait,
        ));
        if self.outage_deadline.is_some() {
            return None;
        }
        if let Some(delay) = self.delay.filter(|_| accepts_wait) {
            return Some(first_wait_tests::wait(json!(delay)));
        }
        if let Some(hold) = self.expected_extension.take() {
            assert_eq!(ask.get("hold_id"), Some(&hold), "{call}");
        }
        if let Some(hold) = ask["hold_id"].as_str() {
            assert!(self.issued_holds.contains(hold), "{call}");
            if self.deny_extension {
                return Some(json!({"decision":"refuse", "limit":limit(), "limits":"set"}));
            }
        }
        let mut held = allow();
        held["limits"] = json!("set");
        held["hold_id"] = ask
            .get("hold_id")
            .cloned()
            .unwrap_or_else(|| json!(format!("{HOLD}/{}", ask["request_id"].as_str().unwrap())));
        self.issued_holds
            .insert(held["hold_id"].as_str().unwrap().to_owned());
        self.last_allowed_hold = held.get("hold_id").cloned();
        Some(held)
    }
}

impl Fixture {
    fn owner_modules(&self) -> Value {
        let verdicts = self.verdicts.lock().unwrap();
        let mut modules = if verdicts
            .key_search
            .as_ref()
            .is_some_and(|search| !search.strict_placement())
        {
            running_owner()
        } else {
            wait_answer_tests::capable()
        };
        if let Some(search) = &verdicts.key_search {
            let provides = modules[0]["capabilities"]["provides"]
                .as_array_mut()
                .unwrap();
            for name in search.capabilities() {
                if !provides.iter().any(|value| value == name) {
                    provides.push(json!(name));
                }
            }
        }
        modules
    }

    pub(in super::super) fn remember_catalog(&self, catalog: &Catalog) {
        *self.catalog.lock().unwrap() = Some(catalog.clone());
    }

    pub(in super::super) fn catalog(&self) -> Option<Catalog> {
        self.catalog.lock().unwrap().clone()
    }

    pub(in super::super) async fn has_owner(&self) -> bool {
        self.owner.lock().await.is_some()
    }

    pub(in super::super) async fn active_connection(
        &self,
        harness: &Harness,
    ) -> Option<Connection> {
        self.owner.lock().await.as_ref()?;
        let shared = harness.credentials();
        let credentials = shared.lock().unwrap();
        Some((
            credentials.spending_tracker.clone(),
            credentials.connection_file_path.clone(),
        ))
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

        let verdicts = Arc::clone(&self.verdicts);
        let owner = Provider::script_tracking_bindings(
            harness,
            self.owner_modules(),
            vec![Reply::Repeat(Arc::new(move |call, capabilities| {
                verdicts
                    .lock()
                    .unwrap()
                    .answer(call, capabilities)
                    .map_or(Reply::Never, Reply::Now)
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
        budget.replace_catalog(&self.owner_modules(), &owner.consumer);
        harness.credentials().lock().unwrap().spending_tracker = budget;
        Ok(())
    }

    pub(in super::super) async fn set_away(&self, away: bool) -> bool {
        if !self.has_owner().await {
            return false;
        }
        let mut verdicts = self.verdicts.lock().unwrap();
        if away {
            // The kit leaves the owner connected but deliberately unanswered.
            verdicts
                .outage_deadline
                .get_or_insert_with(RealVerdictDeadline::keep);
        } else if verdicts.outage_deadline.take().is_some() {
            // The outage continuation already has a hold. Its recovery must
            // extend that hold rather than place another one.
            verdicts.expected_extension = verdicts.last_allowed_hold.clone();
        }
        true
    }

    pub(in super::super) async fn set_wait(&self, delay: Option<i64>) -> bool {
        if !self.has_owner().await {
            return false;
        }
        self.verdicts.lock().unwrap().delay = delay;
        true
    }

    pub(in super::super) async fn set_denial(&self, deny: bool) -> bool {
        if !self.has_owner().await {
            return false;
        }
        self.verdicts.lock().unwrap().deny_extension = deny;
        true
    }

    pub(in super::super) async fn questions(&self) -> Option<Vec<SpendingQuestion>> {
        self.has_owner()
            .await
            .then(|| self.verdicts.lock().unwrap().questions.clone())
    }
}

pub(in super::super) fn restore_connection(harness: &Harness, connection: Option<Connection>) {
    if let Some((budget, path)) = connection {
        // Only the account roster changed. Keep the owner and the holds it
        // already issued when the catalog fixture resets the credentials.
        let shared = harness.credentials();
        let mut credentials = shared.lock().unwrap();
        credentials.spending_tracker = budget;
        credentials.connection_file_path = path;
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
