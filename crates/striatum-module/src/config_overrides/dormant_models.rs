use super::*;
use crate::storage_answers::StoreFailure;
use striatum_core::RouteStateStore;

pub(crate) struct ModelConfigPresence {
    pub dormant_keys: Vec<String>,
    pub manual_upsert_keys: HashSet<String>,
    pub missing_choices: Vec<MissingChoice>,
}

/// A task's setting that names a model which can't be used any more.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct MissingChoice {
    /// The setting, such as `consumers.mason.pin`.
    pub setting: String,
    pub consumer: String,
    pub model: String,
    /// The task has no other model, so all its requests are refused.
    pub stops: bool,
}

#[derive(Default)]
struct DormantModelWarnings {
    version: Option<i64>,
    keys: HashSet<String>,
}

impl DormantModelWarnings {
    fn take_new(&mut self, version: i64, keys: Vec<String>) -> Vec<String> {
        if self.version != Some(version) {
            self.version = Some(version);
            self.keys.clear();
        }
        keys.into_iter()
            .filter(|key| self.keys.insert(key.clone()))
            .collect()
    }
}

impl LiveConfig {
    pub(crate) fn model_config_presence(
        &self,
        store: &striatum_store::SqliteRouteStateStore,
        credentials: Option<&crate::broca_credentials::SharedBrocaCredentials>,
    ) -> Result<ModelConfigPresence, StoreFailure> {
        let mut served = store
            .get_catalog_facts()?
            .into_iter()
            .filter(|row| row.fusiform_present == Some(true))
            .map(|row| row.fact)
            .collect::<Vec<_>>();
        let override_keys = store
            .list_override_route_keys()?
            .into_iter()
            .collect::<HashSet<_>>();
        let mut manual = store
            .get_facts()?
            .into_iter()
            .filter(|fact| {
                override_keys.contains(&make_route_key(
                    &fact.provider_id,
                    &fact.model_id,
                    fact.variant.as_deref(),
                ))
            })
            .collect::<Vec<_>>();
        let mut catalog = None;
        if let Some(credentials) = credentials {
            let credentials = credentials
                .lock()
                .map_err(|_| "credential cache poisoned")?;
            let served_targets = credentials.catalog_targets(&served);
            let manual_targets = credentials.catalog_targets(&manual);
            manual.retain(|fact| {
                !credentials
                    .catalog_retirements
                    .contains(&fact.provider_id, &fact.model_id)
            });
            striatum_core::score_alias::append_alias_rows(&mut served, &served_targets);
            striatum_core::score_alias::append_alias_rows(&mut manual, &manual_targets);
            catalog.clone_from(&credentials.catalog_snapshot);
        }
        // Until the catalog has arrived, every model would look missing.
        let missing_choices = catalog.map_or_else(Vec::new, |catalog| {
            let engines = crate::routing_v1::consumers::engine_declarations();
            let known: HashSet<_> = served
                .iter()
                .chain(&manual)
                .filter(|fact| !fact.decommissioned)
                .map(|fact| striatum_core::make_capacity_key(&fact.provider_id, &fact.model_id))
                .chain(
                    engines
                        .values()
                        .flat_map(|slot| &slot.engines)
                        .map(|engine| format!("{}/{}", engine.provider, engine.model)),
                )
                .collect();
            self.missing_choices(&|model| {
                !catalog.is_decommissioned(model)
                    && (known.contains(model)
                        || catalog.model(model).is_some_and(|row| row.present))
            })
        });
        let dormant_keys = self.dormant_model_keys(&served);
        let manual_upsert_keys = matching_model_keys(dormant_keys.iter(), &manual)
            .into_iter()
            .cloned()
            .collect();
        Ok(ModelConfigPresence {
            dormant_keys,
            manual_upsert_keys,
            missing_choices,
        })
    }

    /// The models that tasks' settings name although `usable` doesn't know them.
    /// A fixed model is never replaced, and an order without a usable entry
    /// doesn't fall back to automatic choice, so those tasks stand still.
    fn missing_choices(&self, usable: &dyn Fn(&str) -> bool) -> Vec<MissingChoice> {
        // Both a model's own name and its variant can follow a colon.
        let missing = |entry: &str| {
            !usable(entry)
                && !entry
                    .rsplit_once(':')
                    .is_some_and(|(model, _)| usable(model))
        };
        let mut choices = Vec::new();
        for (consumer, policy) in &self.config.consumers {
            let mut add = |setting: &str, model: &str, stops: bool| {
                choices.push(MissingChoice {
                    setting: format!("consumers.{consumer}.{setting}"),
                    consumer: consumer.clone(),
                    model: model.to_owned(),
                    stops,
                });
            };
            if let Some(pin) = policy.pin.as_ref().filter(|pin| missing(&pin.model)) {
                add("pin", &pin.model, true);
            }
            for (project, choice) in &policy.projects {
                if missing(&choice.pin) {
                    add(&format!("projects.{project}.pin"), &choice.pin, true);
                }
            }
            // Without a mode of its own, the entry replaces the order that the
            // task's module declares.
            if policy
                .mode
                .is_none_or(|mode| mode == crate::config_policy::ConsumerMode::Ladder)
            {
                let entries = policy.ladder.as_deref().unwrap_or_default();
                let gone: Vec<_> = entries.iter().filter(|entry| missing(entry)).collect();
                for entry in &gone {
                    add("ladder", entry, gone.len() == entries.len());
                }
            }
        }
        choices.sort_by(|a, b| (&a.setting, &a.model).cmp(&(&b.setting, &b.model)));
        choices
    }

    pub(crate) fn dormant_model_keys(&self, facts: &[ModelFact]) -> Vec<String> {
        let configured = &self.config.model_routing.models;
        let served = matching_model_keys(configured.keys(), facts);
        let mut keys = configured
            .keys()
            .filter(|key| !served.contains(*key))
            .cloned()
            .collect::<Vec<_>>();
        keys.sort();
        keys
    }

    pub(crate) fn report_dormant_models(
        &self,
        path: &Path,
        version: i64,
        presence: ModelConfigPresence,
    ) {
        static WARNED: OnceLock<Mutex<HashMap<PathBuf, DormantModelWarnings>>> = OnceLock::new();
        let keys = WARNED
            .get_or_init(Default::default)
            .lock()
            .unwrap()
            .entry(path.to_path_buf())
            .or_default()
            .take_new(version, presence.dormant_keys);
        if !keys.is_empty() {
            let manual = keys
                .iter()
                .filter(|key| presence.manual_upsert_keys.contains(*key))
                .collect::<Vec<_>>();
            eprintln!("[striatum] {} has models entries the catalog doesn't serve (catalog version {version}), so they do nothing: {keys:?}; of these, routes kept by a manual upsert, where the settings still apply: {manual:?}", path.display());
        }
    }
}

fn matching_model_keys<'a>(
    keys: impl Iterator<Item = &'a String>,
    facts: &[ModelFact],
) -> HashSet<&'a String> {
    let catalog = CatalogModelIds::from_facts(facts);
    let served: HashSet<_> = facts.iter().map(fact_model_key).collect();
    keys.filter(|key| canonical_model_key(key, &catalog).is_some_and(|id| served.contains(&id)))
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn absent_manual_upserts_are_reported_but_keep_their_config_overlays() {
        use striatum_store::{dev_descriptor, FusiformCatalogCursor, SqliteRouteStateStore};
        let scratch = cortexkit_test_support::ScratchDir::new("manual-upsert-config-presence");
        let descriptor = dev_descriptor(
            "manual-upsert-config-presence",
            scratch.join("store.sqlite").to_string_lossy().into_owned(),
        );
        let store = SqliteRouteStateStore::open(&descriptor).unwrap();
        let fact = serde_json::from_value(serde_json::json!({
            "providerID": "p", "modelID": "manual",
            "scores": {"elo": 1000, "eq": 1000, "speed": 0}, "confidence": "curated"
        }))
        .unwrap();
        store.upsert_fact(&fact, FactSource::Override).unwrap();
        store
            .apply_fusiform_catalog_snapshot_for_providers(
                &[],
                FusiformCatalogCursor {
                    catalog_version: 42,
                    resolved_at_ms: 123,
                    trust_id: None,
                },
                &HashSet::new(),
                &HashSet::new(),
            )
            .unwrap();
        let config = LiveConfig::new(
            parse_config(r#"{"models":{"p/manual":{"elo":1500},"p/missing":{"elo":1600}}}"#)
                .unwrap(),
            None,
        );
        let presence = config.model_config_presence(&store, None).unwrap();
        assert_eq!(presence.dormant_keys, ["p/manual", "p/missing"]);
        assert_eq!(
            presence.manual_upsert_keys,
            HashSet::from(["p/manual".into()])
        );
        let mut facts = store.get_facts().unwrap();
        config.apply(&mut facts);
        assert_eq!(
            facts
                .iter()
                .find(|fact| fact.model_id == "manual")
                .unwrap()
                .scores
                .elo,
            1500.0
        );
        assert!(!facts.iter().any(|fact| fact.model_id == "missing"));
    }

    #[test]
    fn a_task_that_names_a_missing_model_is_reported_with_what_it_means() {
        let config = LiveConfig::new(
            parse_config(
                r#"{"consumers":{
                    "fixed":{"pin":{"model":"p/gone","variant":"high"}},
                    "kept":{"pin":{"model":"p/here:70b"}, "projects":{"example":{"pin":"p/gone:low"}}},
                    "order":{"mode":"ladder","ladder":["p/gone:high","p/here:high"]},
                    "empty-order":{"mode":"ladder","ladder":["p/gone"]},
                    "unused-order":{"mode":"demand","ladder":["p/gone"]}
                }}"#,
            )
            .unwrap(),
            None,
        );
        let missing = config.missing_choices(&|model| ["p/here", "p/here:70b"].contains(&model));
        let missing: Vec<_> = missing
            .iter()
            .map(|choice| (choice.setting.as_str(), choice.model.as_str(), choice.stops))
            .collect();
        assert_eq!(
            missing,
            [
                ("consumers.empty-order.ladder", "p/gone", true),
                ("consumers.fixed.pin", "p/gone", true),
                ("consumers.kept.projects.example.pin", "p/gone:low", true),
                ("consumers.order.ladder", "p/gone:high", false),
            ]
        );
    }

    #[test]
    fn dormant_keys_are_logged_once_per_catalog_version_even_across_config_edits() {
        let mut warnings = DormantModelWarnings::default();
        let keys = || vec!["p/stale".to_owned()];
        assert_eq!(warnings.take_new(1, keys()), ["p/stale"]);
        assert!(warnings.take_new(1, keys()).is_empty());
        assert!(warnings.take_new(1, Vec::new()).is_empty());
        assert!(warnings.take_new(1, keys()).is_empty());
        assert_eq!(
            warnings.take_new(1, vec!["p/new".into(), "p/stale".into()]),
            ["p/new"]
        );
        assert_eq!(warnings.take_new(2, keys()), ["p/stale"]);
    }
}
