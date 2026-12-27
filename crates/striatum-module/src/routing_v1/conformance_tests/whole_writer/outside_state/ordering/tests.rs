use super::*;
use crate::account_writer as writer;
use striatum_core::route_state_store::{DecisionOutcomeUpdate, RouteStateUpdate};
use striatum_core::RouteOutcome;

impl World {
    pub(super) async fn healed_wall_ordering_witness(&mut self, reload: bool) {
        let route = format!("{}/model-c", fixture::SUBSCRIPTION_PROVIDER);
        for provider_wide in [false, true] {
            let at = self.now as i64;
            let decision = if provider_wide {
                None
            } else {
                // Deliver the wall after selection so the run has no probe
                // authorization, but keep the evidence older than the run.
                self.advance(1);
                Some(self.select_before_wall_delivery(&route, at).await)
            };
            let update = RouteStateUpdate {
                observed_at_ms: Some(at),
                unscoped_wall: true,
                cooldown_until: Some((at + 600_000) as f64),
                last_error: Some("HTTP 503 scheduled maintenance".into()),
                ..Default::default()
            };
            self.write_ordered_wall(provider_wide, &route, &update);
            assert!(
                self.cooled(&route),
                "the ordering witness must start with an enforcing wall"
            );
            if provider_wide {
                self.advance(1);
            }
            let admitted_at = self.now as i64;
            self.advance(1);
            let now = self.now as i64;
            if let Some(decision) = decision {
                let credential = self
                    .catalog
                    .accounts
                    .iter()
                    .find(|row| row.provider == fixture::SUBSCRIPTION_PROVIDER)
                    .unwrap()
                    .credential_id
                    .clone();
                let report = self
                    .ok(
                        Caller::Owner,
                        "route.report",
                        json!({"decision_id":decision,"outcome":"completed","credential_id":credential}),
                    )
                    .await;
                assert_eq!(report["decision_id"], decision);
                assert_eq!(report["outcome"], "completed");
            } else {
                self.command("ordered wall/real serving heal", move |tx| {
                    tx.sql_for_test().heal_serving_fences(
                        fixture::SUBSCRIPTION_PROVIDER,
                        "whole-writer-serving-account",
                        "whole-writer-serving-credential",
                        "model-c",
                        None,
                        admitted_at,
                        now,
                    )
                });
            }
            assert!(
                !self.cooled(&route),
                "a real serving heal must remove the wall first"
            );
            if reload {
                self.reload();
            }
            let delayed = RouteStateUpdate {
                observed_at_ms: Some(at - 1),
                cooldown_until: Some((now + 900_000) as f64),
                last_error: Some("HTTP 503 older delayed report".into()),
                ..update
            };
            self.write_ordered_wall(provider_wide, &route, &delayed);
            assert!(
                !self.cooled(&route),
                "an older {} wall report cannot recreate healed evidence",
                if provider_wide { "provider" } else { "route" }
            );
            self.witness(format!(
                "outside/older_{}/reload={reload}",
                if provider_wide { "provider" } else { "route" }
            ));
        }
    }

    async fn select_before_wall_delivery(&mut self, route: &str, wall_at: i64) -> String {
        let selected = self
            .ok(
                Caller::Owner,
                "route.select",
                json!({"consumer":self.consumer,"requirements":{"iq":30},"pin":route}),
            )
            .await;
        let decision = selected["decision_id"].as_str().unwrap();
        let store = self.harness.store();
        let binding = store.v1_decision(decision).unwrap().unwrap();
        let ledger = store.get_decision_by_id(decision).unwrap().unwrap();
        assert_eq!(binding.created_at_ms, self.now as i64);
        assert!(binding.created_at_ms > wall_at);
        assert_eq!(binding.provider, fixture::SUBSCRIPTION_PROVIDER);
        assert_eq!(binding.model, "model-c");
        assert_eq!(binding.variant, None);
        assert_eq!(ledger.selected_route_key.as_deref(), Some(route));
        assert_eq!(
            ledger.selected_provider_id.as_deref(),
            Some(binding.provider.as_str())
        );
        assert_eq!(
            ledger.selected_model_id.as_deref(),
            Some(binding.model.as_str())
        );
        assert!(crate::account_state::snapshot(store)
            .unwrap()
            .blocks
            .authorizations_of(decision)
            .is_empty());
        decision.to_owned()
    }

    fn write_ordered_wall(&mut self, provider_wide: bool, route: &str, update: &RouteStateUpdate) {
        if provider_wide {
            self.adapter("ordered wall/provider report", |store| {
                writer::record_provider_cooldown(
                    store,
                    fixture::SUBSCRIPTION_PROVIDER,
                    route,
                    route,
                    update,
                )
            });
        } else {
            self.adapter("ordered wall/route report", |store| {
                writer::update_route_state(store, route, route, update)
            });
        }
    }

    pub(super) async fn late_completion_ordering_witness(&mut self, reload: bool) {
        let route = self
            .catalog
            .models
            .iter()
            .find(|row| row.route_key().ends_with(&format!("/{POOL_MODEL}")))
            .unwrap()
            .route_key();
        let mut selected = Vec::new();
        for id in ["before-failure-completion", "later-failure"] {
            selected.push(
                self.ok(
                    Caller::Owner,
                    "route.select",
                    json!({"consumer":self.consumer,
                "requirements":{"iq":30},"pin":route,"affinity":id}),
                )
                .await,
            );
        }
        let launched = self
            .harness
            .store()
            .v1_decision(selected[0]["decision_id"].as_str().unwrap())
            .unwrap()
            .unwrap();
        assert_eq!(launched.created_at_ms, self.now as i64);
        self.advance(1);
        // A v1 report's outcome field records run audit, not model-health
        // evidence. Exercise the separate writer that owns this failure streak.
        self.native_health_outcome(
            &selected[1],
            RouteOutcome::SessionError,
            Some("HTTP 503 upstream unavailable"),
        );
        if reload {
            self.reload();
        }
        self.advance(1);
        self.native_health_outcome(&selected[0], RouteOutcome::Completed, None);
        let (failures, backoff_until): (i64, Option<i64>) = self
            .harness
            .store()
            .with_reader_for_test(|conn| {
                conn.query_row(
                    "SELECT s.consecutive_terminal_failures,
                        (SELECT deadline FROM block WHERE kind='failure' AND is_origin=1
                            AND source_present=1 AND origin_key=s.identity_key)
                     FROM model_route_state s WHERE s.route_key=?1",
                    [&route],
                    |row| Ok((row.get(0)?, row.get(1)?)),
                )
            })
            .expect("the failed report must create route ordering state");
        assert_eq!(
            failures, 1,
            "a completion launched before a later failure cannot reset its sub-threshold streak"
        );
        assert_eq!(
            backoff_until, None,
            "one terminal failure must stay below the backoff threshold"
        );
        self.complete_a_later_run(&route).await;
        self.witness(format!("outside/late_completion/reload={reload}"));
    }

    /// End a failure streak as production does: a run launched after the last
    /// failure completes.
    pub(in super::super::super) async fn complete_a_later_run(&mut self, route: &str) {
        self.advance(1);
        let later = self
            .ok(
                Caller::Owner,
                "route.select",
                json!({"consumer":self.consumer,"requirements":{"iq":30},"pin":route}),
            )
            .await;
        self.advance(1);
        self.native_health_outcome(&later, RouteOutcome::Completed, None);
    }

    fn native_health_outcome(
        &mut self,
        selected: &Value,
        outcome: RouteOutcome,
        error: Option<&str>,
    ) {
        let decision = selected["decision_id"].as_str().unwrap().to_owned();
        let update = DecisionOutcomeUpdate {
            provider_outcome: None,
            outcome,
            last_error: error.map(str::to_owned),
            observed_at_ms: self.now as i64,
            failure_backoff: Default::default(),
        };
        self.command("ordering witness/native model-health report", move |tx| {
            tx.sql_for_test().set_decision_outcome(&decision, &update)
        });
    }
}
