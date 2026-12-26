use super::*;
use crate::broca_credentials::{BrocaCredentials, SharedBrocaCredentials};
use crate::routing_v1::runners::{parse_declaration, DescribeCache};
use cortexkit_claustrum_client::{ListedCredential, ScopedCredentialListing};
use striatum_core::RouteStateStore;
use striatum_store::AccountCommandKind;

const RUNNER: &str = "fixture-provider-runner";
const PROVIDER: &str = "fixture-provider";
const MODEL: &str = "fixture-model";
const ROUTE: &str = "fixture-provider/fixture-model";
const VERSION: i64 = 42;

struct Wire {
    snapshot: Arc<CatalogSnapshot>,
    credentials: SharedBrocaCredentials,
    full_gets: usize,
    plane_reads: BTreeSet<(String, String)>,
}

impl CatalogWire for Wire {
    fn credentials(&self) -> Option<SharedBrocaCredentials> {
        Some(self.credentials.clone())
    }

    async fn catalog_get(&mut self) -> Result<Arc<CatalogSnapshot>, FusiformCatalogError> {
        self.full_gets += 1;
        Ok(self.snapshot.clone())
    }

    async fn catalog_status(&mut self) -> Result<CatalogStatusReply, FusiformCatalogError> {
        Ok(CatalogStatusReply {
            catalog_version: VERSION,
            trust: None,
        })
    }

    async fn close(&mut self) -> Result<(), FusiformCatalogError> {
        Ok(())
    }

    async fn refresh_planes(
        &mut self,
        snapshot: Option<&CatalogSnapshot>,
    ) -> Result<(), FusiformCatalogError> {
        let guard = self.credentials.lock().unwrap();
        if let Some(snapshot) = snapshot.or(guard.catalog_snapshot.as_deref()) {
            self.plane_reads
                .extend(guard.plane_keys_for_catalog(snapshot));
        }
        Ok(())
    }
}

struct ImportRig {
    store: Arc<SqliteRouteStateStore>,
    health: SharedCatalogHealth,
    wire: Wire,
    describe: DescribeCache,
    config_path: PathBuf,
    _dir: Rig,
}

impl ImportRig {
    async fn new(label: &str) -> Self {
        let dir = Rig::new(label);
        let config_path = dir.dir.join("routing.jsonc");
        let config = json!({"runners":[{"module":RUNNER,"via_vault":true}]});
        crate::test_config::write(&config_path, serde_json::to_vec(&config).unwrap()).unwrap();
        crate::config_overrides::initialize_config(&config_path).unwrap();
        let mut credentials = BrocaCredentials::default();
        credentials.runner_declarations.insert(
            RUNNER.into(),
            parse_declaration(&json!({"runner":{"follows_account_choice":true}}))
                .unwrap()
                .unwrap(),
        );
        assert!(credentials.apply_listing(
            &ScopedCredentialListing {
                view: "empty-vault".into(),
                ..Default::default()
            },
            crate::now_ms(),
        ));
        let snapshot = decode_catalog_get(
            &serde_json::to_vec(&json!({
                "catalog_version": VERSION,
                "resolved_at_ms": 42000,
                "quality_scores": {"graded_by":"operator", "graded_at_ms":42000},
                "models": {(ROUTE): {
                    "existence":"present", "model.type":"chat", "limit.context":32000,
                    "capability.tool_call":true, "quality.elo":1400.0, "quality.eq":120.0,
                    "rate.output":{"state":"priced","currency":"USD","units":2,"exponent":0}
                }},
                "curated":[{"model":ROUTE,"auth_methods":["apikey","oauth"]}]
            }))
            .unwrap(),
        )
        .unwrap();
        let mut rig = Self {
            store: Arc::new(dir.store()),
            health: Arc::new(Mutex::new(CatalogReachHealth::new(600_000))),
            wire: Wire {
                snapshot,
                credentials: Arc::new(Mutex::new(credentials)),
                full_gets: 0,
                plane_reads: BTreeSet::new(),
            },
            describe: DescribeCache::default(),
            config_path,
            _dir: dir,
        };
        rig.bootstrap().await;
        assert_eq!(rig.wire.full_gets, 1);
        assert!(rig.wire.plane_reads.is_empty());
        let (wake, rebind) = rig.wakes();
        for wake in [wake, rebind] {
            let _ = tokio::time::timeout(Duration::ZERO, wake.notified()).await;
        }
        assert!(rig.store.get_fact_by_route_key(ROUTE).unwrap().is_none());
        rig
    }

    fn serves(&mut self, keyless: bool) {
        let mut entry = json!({"provider":PROVIDER,"models":[MODEL]});
        if keyless {
            entry["login"] = json!("none");
        }
        assert!(self.describe.reply(
            RUNNER,
            Some(&json!({
                "capabilities":["serves"],
                "serves":{"generation":"fixture-models","entries":[entry]},
            })),
            &mut self.wire.credentials.lock().unwrap(),
            crate::now_ms() as i64,
        ));
    }

    fn listing(&self, view: &str, credentials: Vec<ListedCredential>) {
        assert!(self.wire.credentials.lock().unwrap().apply_listing(
            &ScopedCredentialListing {
                view: view.into(),
                credentials,
                ..Default::default()
            },
            crate::now_ms(),
        ));
    }

    async fn bootstrap(&mut self) -> CycleOutcome {
        bootstrap_cycle(&mut self.wire, &self.store, &self.health, None,)
            .await
            .unwrap()
    }

    async fn poll(&mut self) -> CycleOutcome {
        poll_cycle(&mut self.wire, &self.store, &self.health, None,)
            .await
            .unwrap()
    }

    fn wakes(&self) -> (Arc<tokio::sync::Notify>, Arc<tokio::sync::Notify>) {
        let guard = self.wire.credentials.lock().unwrap();
        (
            guard.catalog_wake.clone(),
            guard.catalog_rebind_wake.clone(),
        )
    }

    async fn after_wake(&mut self) -> CycleOutcome {
        let (wake, rebind) = self.wakes();
        let forced = tokio::time::timeout(
            Duration::from_secs(1),
            wait_for_catalog_cycle(&wake, &rebind, Duration::from_secs(600)),
        )
        .await
        .expect("a provider or listing change must wake the catalog loop");
        if forced {
            self.bootstrap().await
        } else {
            self.poll().await
        }
    }

    fn applies(&self) -> u64 {
        self.store
            .account_command_count_for_test(AccountCommandKind::Maintenance)
    }

    async fn head_choices(&self) -> Value {
        let frame = Frame::build(
            FrameType::Request,
            Flags::new(false, Priority::Interactive, false),
            1,
            1,
            1,
            serde_json::to_vec(&json!({
                "method":"route.head_choices", "params":{"runner_module":RUNNER}
            }))
            .unwrap(),
        )
        .unwrap();
        let (writer, mut replies) = tokio::sync::mpsc::channel(1);
        crate::routing_v1::serve(
            frame,
            1,
            crate::routing_v1::Caller::for_event("broca"),
            &writer,
            &crate::routing_v1::Deps {
                quota_cache: &Default::default(),
                store: &self.store,
                routing_config_path: &self.config_path,
                operator_config_path: &self.config_path,
                broca_credentials: &self.wire.credentials,
            },
        )
        .await
        .unwrap();
        let reply = replies.recv().await.unwrap();
        let body: Value = serde_json::from_slice(&reply.body).unwrap();
        assert_eq!(reply.header.ty, FrameType::Response, "{body}");
        assert_eq!(body["result"]["catalog_version"], VERSION.to_string());
        body["result"]["models"].clone()
    }

    async fn offered_model(&self) -> Value {
        let models = self.head_choices().await;
        models
            .as_array()
            .unwrap()
            .iter()
            .find(|model| model["provider"] == PROVIDER && model["model"] == MODEL)
            .unwrap_or_else(|| panic!("head picker did not offer {ROUTE}: {models}"))
            .clone()
    }
}

fn login(method: &str, version: u64) -> ListedCredential {
    ListedCredential {
        id: format!("fixture-login-{method}"),
        categories: vec!["llm-provider".into()],
        provider_ids: vec![PROVIDER.into()],
        credential_type: method.into(),
        auth_method: Some(method.into()),
        state: "active".into(),
        record_version: version,
        ..Default::default()
    }
}

#[tokio::test]
async fn vault_login_wake_offers_model_without_refetching_catalog() {
    let mut rig = ImportRig::new("provider-login-wake").await;
    rig.serves(false);
    assert_eq!(rig.head_choices().await, json!([]));

    rig.listing("first-login", vec![login("apikey", 1)]);
    let outcome = rig.after_wake().await;
    rig.offered_model().await;
    assert_eq!(
        outcome.get_calls, 0,
        "login must not force a full catalog GET"
    );
    assert!(rig
        .wire
        .plane_reads
        .contains(&(PROVIDER.into(), "apikey".into())));
}

#[tokio::test]
async fn same_version_poll_imports_new_vault_provider_from_published_catalog() {
    let mut rig = ImportRig::new("provider-login-poll").await;
    rig.serves(false);
    rig.listing("first-login", vec![login("apikey", 1)]);

    assert_eq!(rig.poll().await.get_calls, 0);
    rig.offered_model().await;
}

#[tokio::test]
async fn vault_alias_target_growth_imports_even_with_the_same_mapped_provider() {
    let mut rig = ImportRig::new("provider-alias-wake").await;
    let mut alias = login("apikey", 1);
    alias.provider_ids = vec!["fixture-provider-alias".into()];
    rig.listing("unresolved-alias", vec![alias.clone()]);
    rig.after_wake().await;
    assert!(rig.store.get_fact_by_route_key(ROUTE).unwrap().is_none());

    alias.serves.push(PROVIDER.into());
    rig.listing("resolved-alias", vec![alias]);
    assert_eq!(rig.poll().await.get_calls, 0);
    assert!(
        rig.store.get_fact_by_route_key(ROUTE).unwrap().is_some(),
        "the catalog provider behind the alias was not imported"
    );
}

#[tokio::test]
async fn keyless_runner_wake_offers_model_with_empty_vault() {
    let mut rig = ImportRig::new("keyless-provider-wake").await;
    assert_eq!(rig.head_choices().await, json!([]));
    rig.serves(true);

    // Check an ordinary poll too, so missing rows cannot be mistaken for just
    // a missing wake. The pending describe wake must not force a full read.
    assert_eq!(rig.poll().await.get_calls, 0);
    let model = rig.offered_model().await;
    assert!(model.get("billing").is_none(), "{model}");
    assert_eq!(rig.after_wake().await.get_calls, 0);
}

#[tokio::test]
async fn same_provider_listings_check_billing_without_get_or_apply() {
    let mut rig = ImportRig::new("same-provider-listing").await;
    rig.serves(false);
    rig.listing("first-login", vec![login("apikey", 1)]);
    rig.after_wake().await;
    rig.offered_model().await;
    let (gets, applies) = (rig.wire.full_gets, rig.applies());

    let mut key = login("apikey", 1);
    for version in 2..=4 {
        key.record_version = version;
        rig.listing(&format!("token-refreshed-{version}"), vec![key.clone()]);
        rig.after_wake().await;
    }
    rig.listing("another-auth-method", vec![key, login("oauth", 1)]);
    rig.after_wake().await;

    assert_eq!(
        (rig.wire.full_gets - gets, rig.applies() - applies),
        (0, 0),
        "same-provider updates ran extra (full GETs, catalog applies)"
    );
    assert!(rig
        .wire
        .plane_reads
        .contains(&(PROVIDER.into(), "oauth".into())));
}
