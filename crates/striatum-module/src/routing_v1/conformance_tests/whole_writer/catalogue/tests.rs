use super::*;
use crate::account_writer as writer;
use std::collections::HashSet;
use striatum_core::{FactSource, RouteStateStore};
use striatum_store::{FusiformCatalogCursor, FusiformFactUpdate, PersistedVaultRoster};

impl World {
    pub(super) fn catalogue_group(&mut self, nonce: u64) {
        let now = i64::try_from(self.now).unwrap();
        let route = format!("{}/model-c", fixture::SUBSCRIPTION_PROVIDER);
        let mut fact = self
            .harness
            .store()
            .get_fact_by_route_key(&route)
            .unwrap()
            .expect("the shared subscription model exists");
        fact.provider_id = "whole-writer-catalogue".into();
        fact.model_id = format!("generated-{nonce}");
        self.adapter("catalogue/operator row", |store| {
            store.upsert_fact(&fact, FactSource::Override)
        });
        let update = FusiformFactUpdate {
            auth_methods: None,
            login_methods_documented: false,
            provider_id: fact.provider_id.clone(),
            model_id: format!("{}-discovered", fact.model_id),
            present: true,
            context_window: Some(64_000.0),
            max_output_tokens: Some(4_096),
            cost_tier: Some(1.0),
            cost_per_mtok_out: Some(1.0),
            input_rate: None,
            cache_read_rate: None,
            cache_write_rate: None,
            reasoning_rate: None,
            supports_vision: Some(false),
            supports_tool_use: Some(true),
            reasoning_efforts: None,
            catalog_efforts: None,
            canonical_id: None,
            upstream_status: None,
            model_type: None,
            model_kind: None,
            mode_of: None,
            named_only: false,
            lineage: None,
        };
        let one = update.clone();
        let version = i64::try_from(self.sequence).unwrap() + 1;
        self.command("catalogue/incremental", move |tx| {
            tx.sql_for_test().apply_fusiform_catalog(
                &[one.clone()],
                FusiformCatalogCursor {
                    catalog_version: version,
                    resolved_at_ms: now,
                    trust_id: None,
                },
            )
        });
        let one = update.clone();
        let mapped = HashSet::from([fact.provider_id.clone()]);
        let providers = mapped.clone();
        self.command("catalogue/provider incremental", move |tx| {
            tx.sql_for_test().apply_fusiform_catalog_for_providers(
                &[one.clone()],
                FusiformCatalogCursor {
                    catalog_version: version + 1,
                    resolved_at_ms: now,
                    trust_id: None,
                },
                &providers,
            )
        });
        let retained = HashSet::from([
            (fact.provider_id.clone(), fact.model_id.clone()),
            (update.provider_id.clone(), update.model_id.clone()),
        ]);
        let discovered = format!("{}/{}", update.provider_id, update.model_id);
        let settings = self.harness.dir.join("catalogue-reachability.jsonc");
        crate::test_config::write(
            &settings,
            &json!({"runners":[{"module":"catalogue-runner"}]}).to_string(),
        )
        .unwrap();
        let config = crate::config_overrides::settle_live_config(&settings);
        let mut credentials = crate::broca_credentials::BrocaCredentials::default();
        credentials.runner_declarations.insert(
            "catalogue-runner".into(),
            crate::routing_v1::runners::parse_declaration(
                &json!({"runner":{"follows_account_choice":false}}),
            )
            .unwrap()
            .unwrap(),
        );
        {
            let _clock = crate::InjectedClock::set(self.now);
            publish_runner_serves(
                &mut credentials,
                "catalogue-runner",
                &json!({
                    "generation":"discovered-model", "entries":[{"provider":update.provider_id, "models":[update.model_id], "login":"none"}],
                }),
            );
        }
        let credentials = Arc::new(Mutex::new(credentials));
        self.adapter("catalogue/provider snapshot adapter", |store| {
            writer::apply_fusiform_catalog_snapshot_for_providers(
                store,
                &[update],
                FusiformCatalogCursor {
                    catalog_version: version + 2,
                    resolved_at_ms: now,
                    trust_id: None,
                },
                &mapped,
                &retained,
            )?;
            crate::unscored_reachable::refresh(store, &config, &credentials, now).unwrap();
            assert_eq!(
                store.unscored_reachable_model_sightings()?[&discovered].first_seen_ms,
                now
            );
            Ok(())
        });
        self.adapter("catalogue/withdrawal mark", |store| {
            writer::set_fusiform_catalog_withdrawn(store, nonce % 2 == 0)
        });
        let roster = PersistedVaultRoster {
            view: format!("whole-writer-{nonce}"),
            roster_json: "{}".into(),
            fetched_at: now,
        };
        self.adapter("listing/reconcile refreshed login", |store| {
            writer::put_account_vault_roster(store, &roster)?;
            let state = std::sync::Arc::new(std::sync::Mutex::new(
                crate::account_quota::AccountQuotaState::default(),
            ));
            let wire = include_str!(concat!(
                env!("CARGO_MANIFEST_DIR"),
                "/fixtures/claustrum-list-scoped-claude-org-identity-v1.json"
            ));
            let mut current = cortexkit_claustrum_client::decode_list_scoped_reply(
                serde_json::from_str(wire).unwrap(),
            )
            .unwrap();
            crate::tests::assign_recorded_login_provider(&mut current.credentials[0], "anthropic");
            let mut prior = current.clone();
            prior.view = format!("before-org-refresh-{nonce}");
            prior.credentials[0].record_version = 1;
            let account = prior.credentials[0].account_id.as_mut().unwrap();
            account.truncate(account.find(':').unwrap());
            let mut persisted = None;
            crate::account_quota::apply_and_persist_listing(
                store,
                &state,
                &prior,
                now,
                &mut persisted,
            )?;
            crate::account_quota::apply_and_persist_listing(
                store,
                &state,
                &current,
                now,
                &mut persisted,
            )
        });
    }
}
