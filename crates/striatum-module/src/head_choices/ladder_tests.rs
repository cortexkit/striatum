use super::*;

use cortexkit_claustrum_client::ScopedCredentialListing;
use cortexkit_test_support::ScratchDir;
use serde_json::Value;

const TASK: &str = "fixture.task";
const VAULT_RUNNER: &str = "fixture-vault-runner";
const LOCAL_RUNNER: &str = "fixture-local-runner";
const SUBSCRIPTION: &str = "fixture-subscription";
const METERED: &str = "fixture-metered";
const LOCAL: &str = "fixture-local";

struct Fixture {
    scratch: ScratchDir,
    store: SqliteRouteStateStore,
    credentials: BrocaCredentials,
}

impl Fixture {
    fn new(rows: Value, listing: Vec<ListedCredential>) -> Self {
        Self::from_catalog(rows, listing, true)
    }

    fn from_catalog(rows: Value, listing: Vec<ListedCredential>, seed_scores: bool) -> Self {
        let scratch = ScratchDir::new("ladder-choices");
        let store = SqliteRouteStateStore::open(&striatum_store::dev_descriptor(
            "ladder-choices",
            scratch.path().join("store.db").to_string_lossy(),
        ))
        .unwrap();
        let snapshot = fusiform_catalog::decode_catalog_get(
            &serde_json::to_vec(
                &json!({"catalog_version": 1, "resolved_at_ms": 1, "models": rows}),
            )
            .unwrap(),
        )
        .unwrap();
        let (updates, cursor) = snapshot.parts();
        if seed_scores {
            for update in updates {
                let fact = crate::tests::fact(&update.provider_id, &update.model_id);
                store
                    .upsert_fact(&fact, striatum_core::FactSource::Override)
                    .unwrap();
            }
            store.apply_fusiform_catalog(updates, cursor).unwrap();
        } else {
            // First-sight catalog imports do not have an operator's score override.
            let providers = updates.iter().map(|row| row.provider_id.clone()).collect();
            store
                .apply_fusiform_catalog_for_providers(updates, cursor, &providers)
                .unwrap();
        }
        let mut credentials = BrocaCredentials::default();
        credentials.catalog_snapshot = Some(snapshot);
        credentials.apply_listing(
            &ScopedCredentialListing {
                view: "ladder-choices".into(),
                credentials: listing,
                ..Default::default()
            },
            now_ms(),
        );
        Self {
            scratch,
            store,
            credentials,
        }
    }

    fn serves(&mut self, module: &str, via_vault: bool, entries: Value) {
        use crate::routing_v1::runners::{parse_declaration, DescribeCache};
        self.credentials.runner_declarations.insert(
            module.into(),
            parse_declaration(&json!({"runner":{"follows_account_choice":via_vault}}))
                .unwrap()
                .unwrap(),
        );
        assert!(DescribeCache::default().reply(
            module,
            Some(&json!({"capabilities":["serves"], "serves":{
                "generation":"ladder-choices", "entries":entries
            }})),
            &mut self.credentials,
            now_ms() as i64,
        ));
    }

    fn config(&self, settings: Value) -> Arc<config_overrides::LiveConfig> {
        let path = self.scratch.path().join("routing.jsonc");
        crate::test_config::write(&path, serde_json::to_vec(&settings).unwrap()).unwrap();
        config_overrides::settle_live_config(&path)
    }

    fn choices(&self, config: &config_overrides::LiveConfig, consumer: &str) -> Value {
        let consumers = consumers::Catalog::default().effective(config);
        ladder_choices(&self.store, config, &self.credentials, consumer, &consumers).unwrap()
    }
}

fn credential(provider: &str, auth: &str) -> ListedCredential {
    ListedCredential {
        id: format!("{provider}-{auth}"),
        state: "active".into(),
        categories: vec!["llm-provider".into()],
        provider_ids: vec![provider.into()],
        serves: vec![provider.into()],
        credential_type: auth.into(),
        auth_method: Some(auth.into()),
        ..Default::default()
    }
}

fn chat(efforts: &[&str]) -> Value {
    json!({
        "existence":"present", "model.type":"chat", "capability.tool_call":true,
        "capability.reasoning_options":[{"type":"effort", "values":efforts}]
    })
}

#[test]
fn filtered_catalog_ids_still_win_over_effort_suffixes() {
    const BASE: &str = "org/chat:7b";
    const COLLISION: &str = "org/chat:7b:high";
    let mut fixture = Fixture::new(
        json!({
            (format!("{METERED}/{BASE}")):chat(&["none", "high", "medium", "medium"]),
            (format!("{METERED}/{COLLISION}")):chat(&[]),
        }),
        vec![credential(METERED, "apikey")],
    );
    fixture.serves(
        VAULT_RUNNER,
        true,
        json!([{"provider":METERED, "models":"all"}]),
    );
    let config = fixture.config(json!({
        "runners":[{"module":VAULT_RUNNER}],
        "models":{(format!("{METERED}/{COLLISION}")):{"not_for":[TASK]}}
    }));
    let result = fixture.choices(&config, TASK);
    let capacity = format!("{METERED}/{BASE}");
    assert_eq!(
        result,
        json!({"models":[{
            "provider":METERED, "model":BASE, "billing":"per_token", "choices":[
                {"value":capacity},
                {"value":format!("{capacity}:medium"), "variant":"medium"},
                {"value":format!("{capacity}:none"), "variant":"none"},
            ]
        }]})
    );
    let facts = fixture.store.get_facts().unwrap();
    for choice in result["models"][0]["choices"].as_array().unwrap() {
        let parsed = crate::work_model_pin::parse_pin(choice["value"].as_str().unwrap(), &facts)
            .expect("an offered choice is a valid pin");
        assert_eq!(parsed.provider, METERED);
        assert_eq!(parsed.model, BASE);
        assert_eq!(parsed.variant.as_deref(), choice["variant"].as_str());
    }
}

#[test]
fn task_rules_and_allowed_runners_do_not_follow_the_head_picker() {
    let mut fixture = Fixture::new(
        json!({
            (format!("{METERED}/head")):chat(&[]),
            (format!("{METERED}/task")):chat(&["high", "none"]),
            (format!("{LOCAL}/other-runner")):chat(&[]),
        }),
        vec![credential(METERED, "apikey")],
    );
    fixture.serves(
        VAULT_RUNNER,
        true,
        json!([{"provider":METERED,"models":"all"}]),
    );
    fixture.serves(
        LOCAL_RUNNER,
        false,
        json!([{"provider":LOCAL,"models":"all","login":"none"}]),
    );
    let capacity = format!("{METERED}/task");
    let config = fixture.config(json!({
        "runners":[{"module":VAULT_RUNNER}, {"module":LOCAL_RUNNER}],
        "consumers":{(TASK):{"runners":[{"module":VAULT_RUNNER}], "iq":100, "context_tokens":9_000_000}},
        "models":{
            (format!("{METERED}/head")):{"only_for":["head"]},
            (capacity.clone()):{"not_for":[TASK, "head"]},
            (format!("{capacity}/none")):{"not_for":[],"only_for":[TASK],"pin_only":true},
        }
    }));
    let head = choices_for_harness(
        &fixture.store,
        &config,
        &fixture.credentials,
        VAULT_RUNNER,
        None,
    )
    .unwrap();
    assert_eq!(head["models"].as_array().unwrap().len(), 1, "{head}");
    assert_eq!(head["models"][0]["model"], "head");
    assert_eq!(
        fixture.choices(&config, TASK),
        json!({"models":[{
            "provider":METERED, "model":"task", "billing":"per_token", "choices":[
                {"value":format!("{capacity}:none"), "variant":"none"},
            ]
        }]})
    );
}

#[test]
fn billing_uses_standing_coverage_and_never_omits_an_unknown_class() {
    let mut deprecated = chat(&[]);
    deprecated["model.status"] = json!("deprecated");
    let mut non_chat = chat(&[]);
    non_chat["model.type"] = json!("embedding");
    let mut fixture = Fixture::new(
        json!({
            (format!("{METERED}/chat")):chat(&[]),
            (format!("{METERED}/deprecated")):deprecated,
            (format!("{METERED}/non-chat")):non_chat,
            (format!("{SUBSCRIPTION}/chat")):chat(&[]),
            (format!("{LOCAL}/chat")):chat(&[]),
            "fixture-unserved/chat":chat(&[]),
        }),
        vec![
            credential(SUBSCRIPTION, "oauth"),
            credential(METERED, "apikey"),
        ],
    );
    fixture.serves(
        VAULT_RUNNER,
        true,
        json!([
            {"provider":SUBSCRIPTION, "models":"all"},
            {"provider":METERED, "models":"all"},
            {"provider":"fixture-unserved", "models":"all"},
        ]),
    );
    fixture.serves(
        LOCAL_RUNNER,
        false,
        json!([{"provider":LOCAL,"models":"all","login":"none"}]),
    );
    let config = fixture.config(json!({
        "runners":[{"module":VAULT_RUNNER}, {"module":LOCAL_RUNNER}],
        "consumers":{"fixture.metered":{"pay_per_token":true}}
    }));
    let keyless =
        json!({"provider":LOCAL, "model":"chat", "choices":[{"value":format!("{LOCAL}/chat")}]});
    let metered = json!({"provider":METERED, "model":"chat", "billing":"per_token",
        "choices":[{"value":format!("{METERED}/chat")}]});
    let subscription = json!({"provider":SUBSCRIPTION, "model":"chat", "billing":"subscription",
        "choices":[{"value":format!("{SUBSCRIPTION}/chat")}]});
    assert_eq!(
        fixture.choices(&config, TASK),
        json!({"models":[keyless, metered, subscription]})
    );
    assert_eq!(
        fixture.choices(&config, "fixture.metered"),
        json!({"models":[keyless, metered]})
    );
}

#[test]
fn conflicting_reachable_billing_omits_the_whole_model() {
    let mut fixture = Fixture::new(
        json!({(format!("{METERED}/chat")):chat(&["high"])}),
        vec![credential(METERED, "apikey")],
    );
    fixture.serves(
        VAULT_RUNNER,
        true,
        json!([{"provider":METERED,"models":"all"}]),
    );
    fixture.serves(
        LOCAL_RUNNER,
        false,
        json!([{"provider":METERED,"models":"all","login":"none"}]),
    );
    let config = fixture.config(json!({
        "runners":[
                {"module":VAULT_RUNNER, "routes":[format!("{METERED}/chat")]},
            {"module":LOCAL_RUNNER, "routes":[format!("{METERED}/chat/high")]}
        ],
        "consumers":{"fixture.vault":{"runners":[{"module":VAULT_RUNNER}]}}
    }));
    assert_eq!(fixture.choices(&config, TASK), json!({"models":[]}));
    assert_eq!(
        fixture.choices(&config, "fixture.vault")["models"][0]["billing"],
        "per_token"
    );
}

#[test]
fn decision_models_are_only_offered_to_the_dedicated_classifier_consumer() {
    let model = format!("{METERED}/decision");
    let mut fixture = Fixture::from_catalog(
        json!({
            (model.clone()):{
                "existence":"present", "model.kind":"decision", "capability.tool_call":false
            },
            (format!("{METERED}/unscored-chat")):chat(&[]),
        }),
        vec![credential(METERED, "apikey")],
        false,
    );
    let facts = fixture.store.get_facts().unwrap();
    assert_eq!(facts.len(), 2);
    assert!(facts
        .iter()
        .all(|fact| fact.score_provenance == striatum_core::ScoreProvenance::Unscored));
    let chat = facts
        .iter()
        .find(|fact| fact.model_id == "unscored-chat")
        .unwrap();
    assert!(!pickable_fact(chat, true));
    fixture.serves(
        VAULT_RUNNER,
        true,
        json!([{"provider":METERED,"models":"all"}]),
    );
    fixture.credentials.classifier_models.insert(
        crate::legacy_wire::BROCA.into(),
        serde_json::from_value(json!([{
            "model":model, "max_questions":8, "max_items":1,
            "price":{"input_per_mtok_usd":0.01,"output_per_mtok_usd":0},
            "egress_host":"example.test"
        }]))
        .unwrap(),
    );
    let config = fixture.config(json!({
        "runners":[{"module":VAULT_RUNNER}],
        "consumers":{"broca.classifier":{"owner":crate::legacy_wire::BROCA}}
    }));
    assert_eq!(fixture.choices(&config, TASK), json!({"models":[]}));
    assert_eq!(
        fixture.choices(&config, "broca.classifier.other"),
        json!({"models":[{
            "provider":METERED, "model":"decision", "billing":"per_token",
            "choices":[{"value":model}]
        }]})
    );
}

#[test]
fn borrowed_alias_requires_the_same_credential_membership_as_selection() {
    use cortexkit_claustrum_client::{ChargeBasis, ListedCredentialCondition};

    const ALIAS: &str = "fixture-alias";
    for explicit_mapping in [false, true] {
        let established = ListedCredential {
            serves: vec![METERED.into()],
            condition: Some(ListedCredentialCondition {
                reason: "needs_reauth".into(),
                since_ms: now_ms(),
            }),
            ..credential(ALIAS, "apikey")
        };
        let usable = ListedCredential {
            id: "second-key".into(),
            provider_ids: explicit_mapping.then(|| ALIAS.into()).into_iter().collect(),
            charge_basis: ChargeBasis::SubscriptionIncluded,
            ..credential(ALIAS, "apikey")
        };
        let mut fixture = Fixture::new(
            json!({(format!("{METERED}/chat")):chat(&[])}),
            vec![established, usable],
        );
        fixture.serves(
            VAULT_RUNNER,
            true,
            json!([{"provider":ALIAS,"models":"all"}]),
        );
        let config = fixture.config(json!({
            "runners":[{"module":VAULT_RUNNER}],
            "providers":{(ALIAS):{"subscription":true}}
        }));

        let catalog = fixture.store.get_selection_catalog().unwrap();
        assert!(!catalog.providers.contains(ALIAS));
        let (facts, _) = picker_facts(&catalog.facts, &fixture.credentials);
        let fact = facts.iter().find(|fact| fact.provider_id == ALIAS).unwrap();
        let credentials = Arc::new(Mutex::new(fixture.credentials.clone()));
        let production = account_selection::class_context::ClassContext::read_with_catalog(
            &fixture.store,
            &credentials,
            Arc::clone(&config),
            None,
            catalog.facts.clone(),
            &catalog,
            now_ms() as i64,
        )
        .unwrap();
        let class = production.class(fact, false);
        assert!(!class.subscription);
        let usable_ids: Vec<_> = class
            .rows
            .iter()
            .filter(|row| row.condition.is_none())
            .map(|row| row.id.as_str())
            .collect();
        assert_eq!(
            usable_ids,
            if explicit_mapping {
                vec!["second-key"]
            } else {
                vec![]
            }
        );

        let choices = fixture.choices(&config, TASK);
        if explicit_mapping {
            assert_eq!(
                choices,
                json!({"models":[{
                    "provider":ALIAS, "model":"chat", "billing":"per_token",
                    "choices":[{"value":format!("{ALIAS}/chat")}]
                }]})
            );
        } else {
            assert_eq!(choices, json!({"models":[]}));
        }
    }
}
