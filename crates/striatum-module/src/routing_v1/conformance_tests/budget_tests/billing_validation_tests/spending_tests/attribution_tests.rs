use super::*;
use cortexkit_role_routing::SPEND_CHECK_WAIT_CONSUMER;
use subc_protocol::{
    call_mode::CallMode,
    scope::{ScopeAttributes, ScopeKind, ScopeStamp},
    session::ModuleControlRequest,
    BindIdentity, Principal, RouteTarget,
};

const PROJECT: &str = "fixture-original-project";
const AGENT: &str = "fixture-original-agent";

#[derive(Clone, Copy, Debug)]
enum AgentStamp {
    Head,
    Delegated,
}

impl AgentStamp {
    fn field(self) -> &'static str {
        match self {
            Self::Head => "agent_id",
            Self::Delegated => "on_behalf_of_agent",
        }
    }

    fn other(self) -> Self {
        match self {
            Self::Head => Self::Delegated,
            Self::Delegated => Self::Head,
        }
    }
}

#[derive(Clone, Copy)]
struct Attribution {
    stamp: AgentStamp,
    project: Option<&'static str>,
    agent: Option<&'static str>,
}

impl Attribution {
    fn original(stamp: AgentStamp) -> Self {
        Self {
            stamp,
            project: Some(PROJECT),
            agent: Some(AGENT),
        }
    }

    fn stored(self) -> Value {
        let mut stored = json!({});
        if let Some(project) = self.project {
            stored["project_id"] = json!(project);
        }
        if let Some(agent) = self.agent {
            stored["attributed_agent"] = json!({ (self.stamp.field()): agent });
        }
        stored
    }

    async fn bind(self, harness: &Arc<Harness>, channel: u16, epoch: u32) -> Route {
        let reserved = |module_id: &str| Principal::Reserved {
            module_id: module_id.into(),
        };
        let mut attributes = ScopeAttributes::default();
        let (kind, call_mode) = match self.stamp {
            AgentStamp::Head => {
                attributes.agent_id = self.agent.map(str::to_owned);
                (ScopeKind::Head, None)
            }
            AgentStamp::Delegated => {
                attributes.run_id = Some(RUN.into());
                attributes.on_behalf_of_agent = self.agent.map(str::to_owned);
                (ScopeKind::Ephemeral, Some(CallMode::Codemode))
            }
        };
        let mut scope = ScopeStamp::new(reserved("prefrontal"), "fixture-scope", 1, kind)
            .with_owner_authorized(true)
            .with_attributes(attributes);
        scope.project_id = self.project.map(str::to_owned);
        let bind = serde_json::to_value(ModuleControlRequest::RouteBind {
            route_channel: channel,
            epoch,
            target: RouteTarget::ManagementSurface {
                module_id: DEFAULT_MODULE_ID.into(),
            },
            identity: BindIdentity::new("fixture-billing-runner", "fixture-billing-session"),
            principal: Some(reserved(fixture::RUNNER_ONE)),
            consumer_capabilities: Some(
                [SPEND_CHECK_WAIT_CONSUMER, FINAL_ON_RESUME, "causes/v1"]
                    .map(str::to_owned)
                    .into(),
            ),
            role_versions: None,
            admission_facts: None,
            scope: Some(scope),
            call_mode,
        })
        .unwrap();
        let route = harness.bind_frame(bind, channel, epoch).await;
        let caller = route.caller_for_test();
        assert_eq!(caller.attested_module(), Some(fixture::RUNNER_ONE));
        assert_eq!(caller.stamped_project(), self.project);
        assert_eq!(
            caller.attributed_agent().map(|agent| json!(agent)),
            self.agent
                .map(|agent| json!({ (self.stamp.field()): agent }))
        );
        route
    }
}

#[derive(Clone, Copy, Debug)]
enum DecisionSurface {
    Selected,
    ModelPinned,
}

struct Scenario {
    harness: Arc<Harness>,
    runner: Route,
    tracker: Provider,
    question: Value,
    stored_project: Option<String>,
}

impl Scenario {
    async fn start(surface: DecisionSurface, scope: Attribution) -> Self {
        let (subject, _) = setup_billing(true, false, true).await;
        let harness = subject.harness();
        let runner = scope.bind(&harness, harness.reserve_channel(), 1).await;
        let tracker = Provider::script_tracking_bindings(
            &harness,
            owner_capabilities(),
            vec![
                Reply::Now(allow_with_limits()),
                Reply::Now(allow_with_limits()),
                Reply::Now(allow_with_limits()),
            ],
        )
        .await;
        publish(&subject, &[FIRST], Some(2.0)).await;
        let mut admission = request(RUN);
        if matches!(surface, DecisionSurface::Selected) {
            harness.edit_config(|config| {
                config["consumers"][fixture::SUMMARY]["pay_per_token"] = json!(true);
            });
            let consumer = harness
                .bind(reserved(fixture::CONSUMER), Some(PROJECT))
                .await;
            let selected = answer(consumer.call("route.select", &json!({
                "consumer":fixture::SUMMARY,"pin":fixture::HOLD_FIRST,"requirements":{"iq":50},
                "task_ref":"fixture-billing-attribution",
            })).await);
            assert!(selected["decision_id"].is_string(), "{selected}");
            admission["decision_id"] = selected["decision_id"].clone();
        }
        let (admitted, mut question) = start_continuation_from(&runner, RUN, &admission).await;
        assert_eq!(admitted["account"]["credential_id"], FIRST);
        assert_eq!(admitted["budget_hold"]["hold_id"], HOLD);
        assert!(!admitted.to_string().contains("spending_attribution"));
        if let Some(selected) = admission.get("decision_id") {
            question["previous_decision_id"] = selected.clone();
        }
        question["exhausted"]["limit_window"] = json!(BILLING_EXHAUSTED);
        publish(&subject, &[FIRST, B], Some(2.0)).await;

        let calls = trace(&tracker);
        assert_eq!(calls.len(), 1, "{calls:?}");
        assert_eq!(calls[0]["method"], "budget.verdict");
        assert_eq!(calls[0]["params"]["request_id"], RUN);
        assert_eq!(
            calls[0]["params"].get("project_id").and_then(Value::as_str),
            scope.project
        );
        assert_eq!(
            calls[0]["params"].get("agent_id").and_then(Value::as_str),
            scope.agent
        );
        let stored_project = original_project(&harness, &question, surface, scope);
        assert!(saved_question(&harness, &question).is_none());

        Self {
            harness,
            runner,
            tracker,
            question,
            stored_project,
        }
    }

    async fn rebind(&self, scope: Attribution) -> Route {
        let rebound = scope
            .bind(&self.harness, self.runner.channel, self.runner.epoch + 1)
            .await;
        assert!(!self
            .harness
            .routes()
            .is_bound(self.runner.channel, self.runner.epoch));
        rebound
    }
}

fn original_project(
    harness: &Harness,
    question: &Value,
    surface: DecisionSurface,
    scope: Attribution,
) -> Option<String> {
    let store = harness.store();
    let serving =
        crate::account_state::open_preflight_admission(store, &principal(), RUN, NOW as i64)
            .unwrap()
            .expect("stored serving admission");
    assert_eq!(serving.state, "started");
    assert_eq!(serving.run_id.as_deref(), Some(RUN));
    let account_id = serving.decision_id.as_str();
    let account = store
        .account_decision(account_id)
        .unwrap()
        .expect("serving admission's account decision");
    assert_eq!(account.principal, principal());
    assert_eq!(account.admission_id.as_deref(), Some(RUN));
    let decision: Value = serde_json::from_str(&account.decision_json).unwrap();
    assert_eq!(
        decision.get("attributed_agent").cloned(),
        scope
            .agent
            .map(|agent| json!({ (scope.stamp.field()): agent }))
    );
    let context: Value = serde_json::from_str(&account.context_json.unwrap()).unwrap();
    let input = &context["continuation_input"];
    assert_eq!(input["harness"], fixture::RUNNER_ONE);
    assert_eq!(input["auth_method"], "apikey");
    assert_eq!(input["spending_attribution"], scope.stored());
    let previous = question["previous_decision_id"].as_str().unwrap();
    let selected = store.v1_decision(previous).unwrap();
    match surface {
        DecisionSurface::Selected => {
            let selected = selected.expect("stored route.select binding");
            assert_ne!(previous, account_id);
            assert_eq!(selected.runner_module, fixture::RUNNER_ONE);
            assert_eq!(selected.project_id.as_deref(), Some(PROJECT));
            assert_eq!(input["model_decision_id"], previous);
            assert_eq!(input["owner_scope"]["project_id"], PROJECT);
        }
        DecisionSurface::ModelPinned => {
            assert!(selected.is_none());
            assert_eq!(previous, account_id);
            assert_eq!(input.get("model_decision_id"), Some(&Value::Null));
            assert_eq!(input["owner_scope"]["owner"], principal());
        }
    }
    input["owner_scope"]["project_id"]
        .as_str()
        .map(str::to_owned)
}

#[tokio::test]
async fn billing_attribution_unchanged_rebind_can_move_and_replay() {
    let _clock = crate::InjectedClock::set(NOW);
    for surface in [DecisionSurface::Selected, DecisionSurface::ModelPinned] {
        for stamp in [AgentStamp::Head, AgentStamp::Delegated] {
            let scope = Attribution::original(stamp);
            let scenario = Scenario::start(surface, scope).await;
            let rebound = scenario.rebind(scope).await;
            let offer = assert_offer(ask(&rebound, &scenario.question).await, B);
            let calls = trace(&scenario.tracker);
            assert_eq!(calls.len(), 2, "{surface:?} {stamp:?}: {calls:?}");
            assert_extension(&calls[1], &scenario.question, B);
            assert_eq!(calls[1]["params"]["project_id"], PROJECT);
            assert_eq!(calls[1]["params"]["agent_id"], AGENT);
            let saved = saved_question(&scenario.harness, &scenario.question).unwrap();

            let resumed = scope
                .bind(&scenario.harness, rebound.channel, rebound.epoch + 1)
                .await;
            assert_eq!(answer(ask(&resumed, &scenario.question).await), offer);
            assert_eq!(
                trace(&scenario.tracker),
                calls,
                "replay needs no new verdict"
            );
            assert_eq!(
                saved_question(&scenario.harness, &scenario.question),
                Some(saved)
            );
        }
    }
}

#[tokio::test]
async fn billing_attribution_known_empty_can_move_and_replay() {
    let _clock = crate::InjectedClock::set(NOW);
    for surface in [DecisionSurface::Selected, DecisionSurface::ModelPinned] {
        let scope = Attribution {
            stamp: AgentStamp::Head,
            project: None,
            agent: None,
        };
        let scenario = Scenario::start(surface, scope).await;
        let runner = scenario.rebind(scope).await;
        let offer = assert_offer(ask(&runner, &scenario.question).await, B);
        let calls = trace(&scenario.tracker);
        assert_eq!(calls.len(), 2);
        assert_extension(&calls[1], &scenario.question, B);
        assert!(calls[1]["params"].get("project_id").is_none());
        assert!(calls[1]["params"].get("agent_id").is_none());
        assert_eq!(answer(ask(&runner, &scenario.question).await), offer);
        assert_eq!(trace(&scenario.tracker), calls);
    }
}

#[derive(Clone, Copy, Debug)]
enum Move {
    Fresh,
    SavedGrant,
}

async fn assert_rebound_attribution_is_rejected(surface: DecisionSurface, movement: Move) {
    let _clock = crate::InjectedClock::set(NOW);
    let mut cases = Vec::new();
    let mut exposed = 0;
    for stamp in [AgentStamp::Head, AgentStamp::Delegated] {
        let original = Attribution::original(stamp);
        for (change, changed) in [
            (
                "project changed",
                Attribution {
                    project: Some("fixture-other-project"),
                    ..original
                },
            ),
            (
                "project omitted",
                Attribution {
                    project: None,
                    ..original
                },
            ),
            (
                "agent changed",
                Attribution {
                    agent: Some("fixture-other-agent"),
                    ..original
                },
            ),
            (
                "agent omitted",
                Attribution {
                    agent: None,
                    ..original
                },
            ),
            (
                "agent stamp kind changed",
                Attribution {
                    stamp: stamp.other(),
                    ..original
                },
            ),
        ] {
            let scenario = Scenario::start(surface, original).await;
            let grant = if matches!(movement, Move::SavedGrant) {
                let offer = assert_offer(ask(&scenario.runner, &scenario.question).await, B);
                let calls = trace(&scenario.tracker);
                assert_eq!(calls.len(), 2, "{calls:?}");
                assert_extension(&calls[1], &scenario.question, B);
                assert!(saved_question(&scenario.harness, &scenario.question).is_some());
                Some(offer)
            } else {
                None
            };
            let before = trace(&scenario.tracker).len();
            let ledger_before = ledger(&scenario.harness, &scenario.question);
            let runner = scenario.rebind(changed).await;
            let (frame, body) = ask(&runner, &scenario.question).await;
            let calls = trace(&scenario.tracker);
            let calls = &calls[before..];
            let result = &body["result"];
            let offered = frame == FrameType::Response && result["kind"] == "offer";
            let decision = if offered {
                if grant.as_ref() == Some(result) {
                    "exact saved offer"
                } else {
                    "new offer"
                }
            } else {
                result["kind"].as_str().unwrap_or("error")
            };
            let asks: Vec<_> = calls
                .iter()
                .map(|call| {
                    let mut summary = json!({"method":call["method"]});
                    for field in ["project_id", "agent_id", "credential_id", "hold_id"] {
                        if let Some(value) = call["params"].get(field) {
                            summary[field] = value.clone();
                        }
                    }
                    summary
                })
                .collect();
            cases.push(format!(
                "{stamp:?} {change}: recorded project={:?}; Tracker={asks:?}; {decision}, code={}",
                scenario.stored_project,
                if frame == FrameType::Error {
                    &body["code"]
                } else {
                    &result["routing_code"]
                },
            ));
            if frame != FrameType::Response
                || result["kind"] != "refuse"
                || result["routing_code"] != "unknown_decision"
                || !calls.is_empty()
                || ledger(&scenario.harness, &scenario.question) != ledger_before
            {
                exposed += 1;
            } else {
                let restored = original
                    .bind(&scenario.harness, runner.channel, runner.epoch + 1)
                    .await;
                let offer = assert_offer(ask(&restored, &scenario.question).await, B);
                if let Some(saved) = grant {
                    assert_eq!(offer, saved);
                    assert_eq!(trace(&scenario.tracker).len(), before);
                    assert_eq!(ledger(&scenario.harness, &scenario.question), ledger_before);
                } else {
                    let calls = trace(&scenario.tracker);
                    assert_eq!(calls.len(), before + 1, "{calls:?}");
                    assert_extension(&calls[before], &scenario.question, B);
                }
            }
        }
    }
    // Report all attribution changes in one failure so an early leak cannot mask a later case.
    assert_eq!(
        exposed,
        0,
        "{surface:?} {movement:?} exposed a question or offer:\n{}",
        cases.join("\n")
    );
}

// Include allocation rows as well as the per-question evidence: a refusal must
// not leave a replacement reservation or a saved answer behind.
fn ledger(harness: &Harness, question: &Value) -> impl PartialEq + std::fmt::Debug {
    let counts = harness.store().with_reader_for_test(|conn| {
        conn.query_row(
            "SELECT (SELECT count(*) FROM account_decision), (SELECT count(*) FROM account_admission),
                    (SELECT count(*) FROM account_continue), (SELECT count(*) FROM account_observation),
                    (SELECT count(*) FROM account_pin),
                    (SELECT json_group_array(json_array(pin_id, pin_generation, credential_id))
                     FROM (SELECT * FROM account_affinity ORDER BY principal, conversation_hash, provider))",
            [],
            |row| Ok((row.get::<_, i64>(0)?, row.get::<_, i64>(1)?, row.get::<_, i64>(2)?, row.get::<_, i64>(3)?, row.get::<_, i64>(4)?, row.get::<_, String>(5)?)),
        )
    }).unwrap();
    (
        counts,
        saved_question(harness, question),
        exclusions(harness),
        block(harness, question),
    )
}

fn remove_recorded_attribution(harness: &Harness) {
    let store = harness.store();
    let serving =
        crate::account_state::open_preflight_admission(store, &principal(), RUN, NOW as i64)
            .unwrap()
            .unwrap();
    assert_eq!(store.with_writer_for_test(|conn| conn.execute(
        "UPDATE account_decision SET context_json=json_remove(context_json, '$.continuation_input.spending_attribution') WHERE decision_id=?1",
        [&serving.decision_id],
    )).unwrap(), 1);
}

#[tokio::test]
async fn billing_attribution_missing_legacy_proof_fails_closed_even_when_unscoped() {
    let _clock = crate::InjectedClock::set(NOW);
    for surface in [DecisionSurface::Selected, DecisionSurface::ModelPinned] {
        for saved in [false, true] {
            let scope = Attribution {
                stamp: AgentStamp::Head,
                project: None,
                agent: None,
            };
            let scenario = Scenario::start(surface, scope).await;
            if saved {
                assert_offer(ask(&scenario.runner, &scenario.question).await, B);
            }
            remove_recorded_attribution(&scenario.harness);
            let ledger_before = ledger(&scenario.harness, &scenario.question);
            let calls = trace(&scenario.tracker);
            let result = answer(ask(&scenario.runner, &scenario.question).await);
            assert_eq!(
                result["kind"], "refuse",
                "{surface:?}, saved={saved}: {result}"
            );
            assert_eq!(result["routing_code"], "unknown_decision", "{result}");
            assert_eq!(trace(&scenario.tracker), calls);
            assert_eq!(ledger(&scenario.harness, &scenario.question), ledger_before);
        }
    }
}

#[tokio::test]
async fn billing_attribution_selected_fresh_move_rejects_rebound_scope() {
    assert_rebound_attribution_is_rejected(DecisionSurface::Selected, Move::Fresh).await;
}

#[tokio::test]
async fn billing_attribution_pinned_fresh_move_rejects_rebound_scope() {
    assert_rebound_attribution_is_rejected(DecisionSurface::ModelPinned, Move::Fresh).await;
}

#[tokio::test]
async fn billing_attribution_selected_saved_grant_rejects_rebound_scope() {
    assert_rebound_attribution_is_rejected(DecisionSurface::Selected, Move::SavedGrant).await;
}

#[tokio::test]
async fn billing_attribution_pinned_saved_grant_rejects_rebound_scope() {
    assert_rebound_attribution_is_rejected(DecisionSurface::ModelPinned, Move::SavedGrant).await;
}

#[tokio::test]
async fn billing_attribution_survives_restart_and_three_successive_moves() {
    let _clock = crate::InjectedClock::set(NOW);
    const D: &str = "fixture-spending-d";
    for surface in [DecisionSurface::Selected, DecisionSurface::ModelPinned] {
        // The model selection carries a different project than the binding
        // that actually admitted the run.
        let scope = Attribution {
            project: Some("fixture-admitting-project"),
            ..Attribution::original(AgentStamp::Delegated)
        };
        let scenario = Scenario::start(surface, scope).await;
        let harness = spend_kit_tests::reopen_checkpoint(&scenario.harness, "billing-attribution");
        let (subject, _) = setup_with_harness(harness.clone(), true, true).await;
        harness.credentials().lock().unwrap().spending_tracker =
            crate::routing_v1::budget::Budget::restore(harness.store()).unwrap();
        harness.edit_config(|config| {
            config["providers"][fixture::SUBSCRIPTION_PROVIDER]["subscription"] = json!(false);
        });
        let tracker = Provider::script_tracking_bindings(
            &harness,
            owner_capabilities(),
            (0..4).map(|_| Reply::Now(allow_with_limits())).collect(),
        )
        .await;
        let runner = scope.bind(&harness, harness.reserve_channel(), 1).await;
        let wrong = Attribution {
            project: Some(PROJECT),
            agent: Some("fixture-other-agent"),
            ..scope
        }
        .bind(&harness, harness.reserve_channel(), 2)
        .await;
        let mut question = scenario.question;
        let mut keys = vec![FIRST];
        for (index, key) in [B, C, D].into_iter().enumerate() {
            keys.push(key);
            publish(&subject, &keys, Some(2.0)).await;
            let before = trace(&tracker);
            let refused = answer(ask(&wrong, &question).await);
            assert_eq!(refused["kind"], "refuse", "{refused}");
            assert_eq!(refused["routing_code"], "unknown_decision", "{refused}");
            assert_eq!(trace(&tracker), before);
            assert!(saved_question(&harness, &question).is_none());

            let offer = assert_offer(ask(&runner, &question).await, key);
            assert!(!offer.to_string().contains("spending_attribution"));
            let calls = trace(&tracker);
            let extension = calls.last().unwrap();
            assert_extension(extension, &question, key);
            assert_eq!(extension["params"]["project_id"], scope.project.unwrap());
            assert_eq!(extension["params"]["agent_id"], AGENT);
            let id = offer["decision_id"].as_str().unwrap();
            let store = harness.store();
            let reservation = store
                .account_read(|tx| tx.continued_reservation(&principal(), RUN, RUN, id))
                .unwrap()
                .unwrap();
            let row = store
                .account_read(|tx| tx.admission(&principal(), &reservation))
                .unwrap()
                .unwrap();
            let decision = store.account_decision(&row.decision_id).unwrap().unwrap();
            let context: Value = serde_json::from_str(&decision.context_json.unwrap()).unwrap();
            assert_eq!(
                context["continuation_input"]["spending_attribution"],
                scope.stored()
            );

            let observed = answer(runner.call("route.account_observe", &json!({
                "kind":"admission_started", "event_id":format!("fixture-start-move-{index}"),
                "admission_id":RUN, "run_id":RUN, "served_account_id":offer["account"],
                "credential_id":offer["credential_id"],
            })).await);
            let effects = observed["observation"]["effects"].as_array().unwrap();
            assert!(
                effects.iter().any(|entry| {
                    let effect: Value = serde_json::from_str(entry.as_str().unwrap()).unwrap();
                    effect["effect"] == "continuation_used"
                }),
                "{observed}"
            );
            assert_eq!(answer(ask(&runner, &question).await), offer);
            assert_eq!(trace(&tracker), calls);
            question["selection_id"] = json!(format!("fixture-billing-move-{}", index + 2));
            question["previous_decision_id"] = offer["decision_id"].clone();
            question["exhausted"]["credential_id"] = offer["credential_id"].clone();
            question["exhausted"]["account"] = offer["account"].clone();
        }
    }
}

#[tokio::test]
async fn billing_attribution_leaves_project_and_covered_only_refusals_unchanged() {
    use cortexkit_role_routing::capabilities::COST_NOTHING_EXTRA;

    let _clock = crate::InjectedClock::set(NOW);
    describe::with_candidate_capabilities(&[COST_NOTHING_EXTRA, ACCOUNT_CONTINUE_BILLING], async {
        for project_rule in [false, true] {
            let (subject, _) = setup_billing(true, true, true).await;
            let harness = subject.harness();
            let scope = Attribution {
                project: project_rule.then_some(crate::managed_settings::test_daemon::ID),
                ..Attribution::original(AgentStamp::Head)
            };
            let runner = scope.bind(&harness, harness.reserve_channel(), 1).await;
            let tracker =
                Provider::script_tracking_bindings(&harness, owner_capabilities(), vec![]).await;
            publish(&subject, &[FIRST], Some(2.0)).await;
            {
                let shared = harness.credentials();
                let mut credentials = shared.lock().unwrap();
                let mut rows = credentials.listed_credentials().to_vec();
                rows.iter_mut()
                    .find(|row| row.id == FIRST)
                    .unwrap()
                    .charge_basis = cortexkit_claustrum_client::ChargeBasis::SubscriptionIncluded;
                credentials.apply_listing(
                    &ScopedCredentialListing {
                        view: "fixture-attributed-plan-key".into(),
                        credentials: rows,
                        grant_tuples: crate::broca_credentials::every_permission(),
                        ..Default::default()
                    },
                    NOW,
                );
            }
            subject
                .configure_usage_reading(FIRST, "five_hour", 10, NOW)
                .await
                .unwrap();
            let mut admission = request(RUN);
            if project_rule {
                const CONSUMER: &str = "prefrontal.fixture-billing-project";
                let project = scope.project.unwrap();
                harness.edit_config(|config| {
                    config["consumers"][CONSUMER] = json!({
                        "owner":fixture::CONSUMER.trim_start_matches("reserved:"), "mode":"demand",
                    });
                });
                harness
                    .credentials()
                    .lock()
                    .unwrap()
                    .runner_declarations
                    .get_mut(fixture::RUNNER_ONE)
                    .unwrap()
                    .follows_account_choice = true;
                harness.project_daemon().await.set(
                    project,
                    json!({
                        "delegated_providers":[fixture::SUBSCRIPTION_PROVIDER],
                    }),
                );
                let consumer = harness
                    .bind(reserved(fixture::CONSUMER), Some(project))
                    .await;
                let selected = answer(consumer.call("route.select", &json!({
                    "consumer":CONSUMER,"pin":fixture::HOLD_FIRST,"requirements":{"iq":50},
                })).await);
                let id = selected["decision_id"].as_str().unwrap();
                assert!(
                    harness
                        .store()
                        .bound_decision(id)
                        .unwrap()
                        .unwrap()
                        .facts
                        .project_nonpayable
                );
                admission["decision_id"] = json!(id);
            } else {
                admission["cost"] = json!("nothing_extra");
            }
            let (served, mut question) = start_continuation_from(&runner, RUN, &admission).await;
            assert_eq!(served["account"]["credential_id"], FIRST);
            assert!(served.get("budget_hold").is_none());
            if let Some(selected) = admission.get("decision_id") {
                question["previous_decision_id"] = selected.clone();
            } else {
                assert_eq!(served["cost"], "nothing_extra");
            }
            publish(&subject, &[FIRST, B], Some(2.0)).await;
            harness.edit_config(|config| {
                config["providers"][fixture::SUBSCRIPTION_PROVIDER]["subscription"] = json!(false);
            });
            question["exhausted"]["limit_window"] = json!(BILLING_EXHAUSTED);
            let refused = answer(ask(&runner, &question).await);
            assert_eq!(
                refused,
                json!({"kind":"refuse", "routing_code":"unknown_decision", "detail":PAID_KEY_ERROR})
            );
            assert_no_evidence(&harness, &question);
            remove_recorded_attribution(&harness);
            question["selection_id"] = json!("fixture-legacy-restricted-billing");
            let before = ledger(&harness, &question);
            assert_eq!(answer(ask(&runner, &question).await), refused);
            assert_eq!(ledger(&harness, &question), before);
            assert!(trace(&tracker).is_empty());
        }
    })
    .await;
}

#[tokio::test]
async fn quota_continuation_offers_and_replays_even_without_billing_attribution() {
    let _clock = crate::InjectedClock::set(NOW);
    let (subject, _) = setup_billing(true, true, true).await;
    let harness = subject.harness();
    let scope = Attribution::original(AgentStamp::Head);
    let runner = scope.bind(&harness, harness.reserve_channel(), 1).await;
    let tracker = Provider::script_tracking_bindings(&harness, owner_capabilities(), vec![]).await;
    publish(&subject, &[FIRST], Some(2.0)).await;
    let (served, mut question) = start_continuation(&runner, RUN).await;
    assert_eq!(served["account"]["credential_id"], FIRST);
    question["exhausted"]["limit_window"] = json!("seven_day");
    publish(&subject, &[FIRST, B], Some(2.0)).await;
    remove_recorded_attribution(&harness);

    let other = Attribution {
        agent: None,
        project: None,
        ..scope
    }
    .bind(&harness, harness.reserve_channel(), 1)
    .await;
    let (frame, reply) = other.call("route.account_for", &question).await;
    assert_eq!(frame, FrameType::Response, "{reply}");
    assert_eq!(reply["result"]["kind"], "offer", "{reply}");
    assert_eq!(reply["result"]["credential_id"], B);
    assert_eq!(
        answer(runner.call("route.account_for", &question).await),
        reply["result"]
    );
    assert!(trace(&tracker).is_empty());
}
