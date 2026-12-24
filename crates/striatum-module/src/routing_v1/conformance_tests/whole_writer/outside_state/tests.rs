use super::*;

#[path = "ordering/tests.rs"]
mod ordering;

impl World {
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
async fn omitted_lease_and_closed_admission_rows_keep_their_wire_contract_on_reload() {
    let _clock = crate::InjectedClock::set(START);
    let mut world = World::new("outside-state-witness-driver").await;
    world.outside_state_witnesses(1).await;
}
