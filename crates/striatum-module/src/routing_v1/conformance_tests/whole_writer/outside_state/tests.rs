use super::*;

#[path = "ordering/tests.rs"]
mod ordering;

impl World {
    pub(super) async fn completion_replay_witness(&mut self, seed: u64) {
        // Keep this admission separate from the randomized request groups,
        // but include its real handlers in this seed's producer trace.
        // The ledger and the allocator need the same clock: the store caps
        // each anonymous restriction at one hour from its observation.
        let _clock = crate::InjectedClock::set(START);
        let inputs = striatum_store::replay::Inputs::new(START as i64);
        let _inputs = inputs.install();
        let mut world = World::with_trace(&format!("completion-{seed}"), self.trace.clone()).await;
        world.replay = Some(inputs);
        // Only Agent Coordination can report this form of completion, and
        // only for a selection it made itself.
        world.harness.edit_config(|config| {
            config["consumers"]["prefrontal.completion"] = json!({"owner":"prefrontal", "iq":30});
        });
        let provider = fixture::SUBSCRIPTION_PROVIDER;
        let route = format!("{provider}/model-c");
        let selected = world
            .ok(
                Caller::Coordination,
                "route.select",
                json!({
                    "consumer":"prefrontal.completion", "requirements":{"iq":30}, "pin":route
                }),
            )
            .await;
        let decision = selected["decision_id"].as_str().unwrap();
        let admission = world
            .ok(
                Caller::Runner,
                "route.account_for",
                json!({
                    "decision_id":decision, "provider":provider, "model":"model-c",
                    "conversation_key":"completion", "admission_id":"completion"
                }),
            )
            .await;
        let report = json!({"decisionID":decision,"outcome":"completed","providerOutcome":{
            "accountRef":admission["account"]["account_id"],
            "credentialId":admission["account"]["credential_id"]
        }});
        let store = Arc::clone(world.harness.store());
        let selected_at = store
            .get_decision_by_id(decision)
            .unwrap()
            .unwrap()
            .created_at as i64;
        assert_eq!(selected_at, world.now as i64);
        for (age, replay) in [(2, false), (1, true)] {
            // Both pieces of evidence predate the run. Only the first delivery
            // of the completion can lift one, even if another arrives later.
            let update = striatum_core::RouteStateUpdate {
                observed_at_ms: Some(selected_at - age),
                cooldown_until: Some((world.now + 60_000) as f64),
                unscoped_wall: true,
                ..Default::default()
            };
            world.adapter("completion/late wall", |s| {
                crate::account_writer::update_route_state(s, &route, &route, &update)
            });
            assert!(
                world.cooled(&route),
                "missing restriction before replay={replay}"
            );
            let first = world.trace.entries().len();
            let reply = world
                .ok(
                    Caller::Coordination,
                    "route.set_decision_outcome",
                    report.clone(),
                )
                .await;
            assert_eq!(reply["ok"], true);
            assert_eq!(world.cooled(&route), replay);
            assert_eq!(
                store
                    .get_decision_by_id(decision)
                    .unwrap()
                    .unwrap()
                    .outcome
                    .as_deref(),
                Some("completed")
            );
            let entries = world.trace.entries();
            let called = |name| entries[first..].iter().filter(|e| e.name == name).count();
            assert_eq!(
                called("account_tx::account_selection::record_first_routing_completion"),
                1
            );
            assert_eq!(
                called("account_tx::report_delivery::heal_report_selected_route"),
                usize::from(!replay)
            );
        }
        self.witness("completion_replay");
    }

    pub(super) async fn outside_state_witnesses(&mut self, seed: u64) {
        for reload in [false, true] {
            let _clock = crate::InjectedClock::set(START);
            let mut world = World::new(&format!("outside-state-{seed}-{reload}")).await;
            world.closed_admission_observation_witness(reload).await;
            world.healed_wall_ordering_witness(reload).await;
            world.late_completion_ordering_witness(reload).await;
            self.inherit_witnesses(&world);
        }
    }

    async fn closed_admission_observation_witness(&mut self, reload: bool) {
        let id = "outside-state-closed-admission";
        let admitted = self
            .ok(
                Caller::Runner,
                "route.account_for",
                json!({
            "provider":fixture::SUBSCRIPTION_PROVIDER,"model":"model-c",
            "conversation_key":id,"admission_id":id}),
            )
            .await;
        self.ok(
            Caller::Runner,
            "route.account_observe",
            json!({"kind":"admission_started",
            "event_id":"outside-state-start","admission_id":id,"run_id":id}),
        )
        .await;
        self.ok(
            Caller::Runner,
            "route.account_observe",
            json!({"kind":"run_finished",
            "event_id":"outside-state-finish","admission_id":id,"run_id":id}),
        )
        .await;
        if reload {
            self.reload();
        }
        assert!(
            crate::account_state::snapshot(self.harness.store())
                .unwrap()
                .admissions
                .open_admission(&format!("reserved:{}", fixture::RUNNER_ONE), id)
                .is_none(),
            "the witness must exercise the keyed closed-row lookup, not an open cached admission"
        );
        let params = json!({"kind":"attempt","event_id":"outside-state-after-finish",
            "admission_id":id,"run_id":id,"served_account_id":admitted["account"]["account_id"],
            "credential_id":admitted["account"]["credential_id"],"attempt_outcome":{"status":"served_empty"}});
        let late = self
            .ok(Caller::Runner, "route.account_observe", params.clone())
            .await;
        assert_eq!(
            late["observation"]["bound"], true,
            "a closed admission remains attributable: {late}"
        );
        assert_eq!(
            late["observation"]["duplicate"], false,
            "the observation is a new event: {late}"
        );
        let replay = self
            .ok(Caller::Runner, "route.account_observe", params)
            .await;
        assert_eq!(replay["observation"]["bound"], true, "{replay}");
        assert_eq!(
            replay["observation"]["duplicate"], true,
            "a retried closed-row observation is still deduplicated: {replay}"
        );
        self.witness(format!("outside/closed_observation/reload={reload}"));
    }
}

#[tokio::test]
async fn repeated_completion_cannot_lift_another_route_restriction() {
    let _clock = crate::InjectedClock::set(START);
    let mut world = World::new("completion-replay-driver").await;
    world.completion_replay_witness(1).await;
}

#[tokio::test]
async fn omitted_lease_and_closed_admission_rows_keep_their_wire_contract_on_reload() {
    let _clock = crate::InjectedClock::set(START);
    let mut world = World::new("outside-state-witness-driver").await;
    world.outside_state_witnesses(1).await;
}
