use super::*;

#[path = "supply_tests.rs"]
mod supply_tests;

struct World {
    harness: Arc<Harness>,
    producer: Producer,
    trust: Arc<CatalogTrust>,
    refresh: Option<Loop>,
}

impl World {
    /// Load a catalog under the recorded verified id through the refresh loop.
    async fn loaded(label: &str) -> Self {
        let harness = Harness::new(label);
        prepare_pick(&harness);
        let trust = install_trust(&harness);
        trust.put(Some(sample!("verified-file")));
        let producer = Producer::start(&harness, Some(VERIFIED)).await;
        let refresh = Some(producer.run_loop(&harness));
        eventually("the first catalog", || all_loaded(&harness, VERIFIED)).await;
        Self {
            harness,
            producer,
            trust,
            refresh,
        }
    }

    fn wake(&self) {
        let credentials = self.harness.credentials();
        credentials.lock().unwrap().catalog_rebind_wake.notify_one();
    }

    fn stored_id(&self) -> Option<String> {
        self.harness
            .store()
            .fusiform_catalog_cursor()
            .unwrap()
            .unwrap()
            .trust_id
    }

    fn health(&self) -> Value {
        self.harness
            .catalog_health
            .lock()
            .unwrap()
            .snapshot(crate::now_ms())
    }

    async fn expect_picks(&self, id: &str) {
        for (ty, reply) in [select(&self.harness).await, admit(&self.harness, id).await] {
            assert_eq!(ty, FrameType::Response, "{reply}");
        }
    }
}

#[tokio::test]
async fn recovery_refreshes_even_when_the_catalog_version_did_not_move() {
    let world = World::loaded("catalog-trust-recovery").await;
    world.expect_picks("before").await;
    assert_eq!(world.stored_id().as_deref(), Some(VERIFIED));

    world.producer.set(|served| {
        served.raw = HashMap::from([
            (
                "status",
                (FrameType::Response, sample!("withdrawn-status").to_vec()),
            ),
            (
                "page 1",
                (FrameType::Error, sample!("withdrawn-catalog-get").to_vec()),
            ),
        ]);
    });
    world.trust.put(Some(sample!("withdrawn-file")));
    assert_withdrawn(&select(&world.harness).await, "withdrawn", true);

    world.producer.set(|served| {
        served.raw.clear();
        served.id = Some(RECOVERED.into());
    });
    world.trust.put(Some(sample!("recovered-file")));
    // The polling interval is ten minutes, so only this refusal can start it.
    assert_not_ready(
        &select(&world.harness).await,
        Some(("catalog_reloading", "wait")),
    );
    eventually("the recovered catalog", || {
        all_loaded(&world.harness, RECOVERED)
    })
    .await;
    assert_eq!(world.stored_id().as_deref(), Some(RECOVERED));
    let version = world
        .harness
        .store()
        .fusiform_catalog_cursor()
        .unwrap()
        .unwrap();
    assert_eq!(version.catalog_version, VERSION);
    world.trust.forget();
    world.expect_picks("after").await;
}

#[tokio::test]
async fn variant_marks_follow_the_catalog_id_they_were_read_under() {
    let world = World::loaded("catalog-trust-variant-marks").await;
    let marked = || {
        let stored = world.harness.store().get_facts().unwrap();
        let credentials = world.harness.credentials();
        let guard = credentials.lock().unwrap();
        let snapshot = guard.catalog_snapshot.as_ref().unwrap();
        let loaded = snapshot
            .named_only_ids()
            .any(|(provider, model)| format!("{provider}/{model}") == KEY);
        let stored = stored.iter().any(|fact| {
            fact.named_only && format!("{}/{}", fact.provider_id, fact.model_id) == KEY
        });
        (stored, loaded)
    };
    assert_eq!(marked(), (false, false));

    // The new catalog marks the model without a new version number, and one of
    // its pages still belongs to the old catalog.
    world.producer.set(|served| {
        served.calls.clear();
        served.id = Some(RECOVERED.into());
        served.models[KEY]["model.variant_of"] =
            json!({"model_id":null,"levels":["spot"],"region":null});
        served.parts.insert("page 2", Some(VERIFIED.into()));
    });
    world.trust.put(Some(sample!("recovered-file")));
    assert_not_ready(
        &select(&world.harness).await,
        Some(("catalog_reloading", "wait")),
    );
    eventually("a dropped refresh", || world.producer.count("page 2") >= 2).await;
    assert_eq!(marked(), (false, false));

    world.producer.set(|served| served.parts.clear());
    eventually("the marked catalog", || {
        all_loaded(&world.harness, RECOVERED)
    })
    .await;
    assert_eq!(marked(), (true, true));
}

#[tokio::test]
async fn a_withdrawal_is_not_an_outage_to_the_refresh_loop() {
    // Both ways the loop can learn of it: a status, and a refused read.
    for by_status in [true, false] {
        let world = World::loaded("catalog-trust-not-an-outage").await;
        let facts = world.harness.store().get_facts().unwrap();
        world.producer.set(|served| {
            served.calls.clear();
            served.raw.insert(
                "page 1",
                (FrameType::Error, sample!("withdrawn-catalog-get").to_vec()),
            );
            if by_status {
                served.raw.insert(
                    "status",
                    (FrameType::Response, sample!("withdrawn-status").to_vec()),
                );
            }
        });
        world.trust.put(Some(sample!("withdrawn-file")));
        let credentials = world.harness.credentials();
        if by_status {
            world.wake();
        } else {
            credentials.lock().unwrap().catalog_wake.notify_one();
        }
        let call = if by_status { "status" } else { "page 1" };
        eventually("the withdrawn cycle", || world.producer.count(call) == 1).await;
        // A failed poll is retried after three seconds.
        tokio::time::sleep(Duration::from_millis(3_500)).await;
        assert_eq!(world.producer.count(call), 1);
        let health = world.health();
        assert!(health["lastError"].is_null(), "{health}");
        assert_eq!(health["reach"], "reached", "{health}");
        assert_eq!(world.harness.store().get_facts().unwrap(), facts);
        assert!(all_loaded(&world.harness, VERIFIED));
        assert!(world.harness.store().fusiform_catalog_withdrawn().unwrap());
    }
}

#[tokio::test]
async fn a_refresh_with_parts_from_different_catalogs_is_dropped() {
    for part in ["page 2", "plane", "prices", "grades"] {
        for other in [Some(RESTORED), None] {
            let world = World::loaded("catalog-trust-mixed").await;
            world.producer.set(|served| {
                served.calls.clear();
                served.id = Some(RECOVERED.into());
                served.parts.insert(part, other.map(str::to_owned));
            });
            world.trust.put(Some(sample!("recovered-file")));
            assert_not_ready(
                &select(&world.harness).await,
                Some(("catalog_reloading", "wait")),
            );
            // Reading the part twice means the cycle started again.
            eventually(part, || world.producer.count(part) >= 2).await;
            assert!(all_loaded(&world.harness, VERIFIED), "{part} {other:?}");
            assert_eq!(world.stored_id().as_deref(), Some(VERIFIED));
            world.trust.forget();
            assert_not_ready(
                &select(&world.harness).await,
                Some(("catalog_reloading", "wait")),
            );

            world.producer.set(|served| served.parts.clear());
            eventually("one consistent catalog", || {
                all_loaded(&world.harness, RECOVERED)
            })
            .await;
        }
    }
}

#[tokio::test]
async fn a_slow_refresh_that_ends_under_an_old_id_is_dropped() {
    let world = World::loaded("catalog-trust-slow").await;
    let (reached, release) = (Arc::new(Semaphore::new(0)), Arc::new(Semaphore::new(0)));
    world.producer.set(|served| {
        served.id = Some(RECOVERED.into());
        served.hold = Some(("prices", reached.clone(), release.clone()));
        served.calls.clear();
    });
    world.trust.put(Some(sample!("recovered-file")));
    assert_not_ready(
        &select(&world.harness).await,
        Some(("catalog_reloading", "wait")),
    );
    // Every other part has been read when trust changes again.
    reached.acquire().await.unwrap().forget();
    world.trust.put(Some(sample!("restored-file-after")));
    world.producer.set(|served| served.hold = None);
    release.add_permits(1);
    eventually("the next cycle", || world.producer.count("status") >= 2).await;
    assert!(
        all_loaded(&world.harness, VERIFIED),
        "{:?}",
        ids(&world.harness)
    );
    assert_eq!(world.stored_id().as_deref(), Some(VERIFIED));

    world
        .producer
        .set(|served| served.id = Some(RESTORED.into()));
    eventually("the current catalog", || {
        all_loaded(&world.harness, RESTORED)
    })
    .await;
    world.trust.forget();
    world.expect_picks("restored").await;
}

#[tokio::test]
async fn plan_prices_read_on_their_own_must_match_the_loaded_catalog() {
    let world = World::loaded("catalog-trust-prices").await;
    let credentials = world.harness.credentials();
    let before = credentials.lock().unwrap().plan_prices.clone();
    for id in [Some(RECOVERED), None] {
        let mut prices = json!({"prices":[]});
        if let Some(id) = id {
            prices["trust_id"] = json!(id);
        }
        crate::catalog_trust::publish_plan_prices(&credentials, &prices).await;
        assert_eq!(credentials.lock().unwrap().plan_prices, before);
    }
    let same = json!({"prices":[],"trust_id":VERIFIED});
    crate::catalog_trust::publish_plan_prices(&credentials, &same).await;
    assert_eq!(credentials.lock().unwrap().plan_prices, same);
    world.trust.put(Some(sample!("withdrawn-file")));
    crate::catalog_trust::publish_plan_prices(&credentials, &before).await;
    assert_eq!(credentials.lock().unwrap().plan_prices, same);
}

#[tokio::test]
async fn an_upgraded_model_catalog_replaces_a_copy_without_an_id() {
    let harness = Harness::new("catalog-trust-upgrade");
    prepare_pick(&harness);
    let trust = install_trust(&harness);
    let producer = Producer::start(&harness, None).await;
    let refresh = producer.run_loop(&harness);
    eventually("the older catalog", || {
        ids(&harness).starts_with(&[None, None]) && ids(&harness).len() == 2
    })
    .await;
    // Model Catalog is upgraded, and has a catalog in use already.
    producer.set(|served| {
        served.raw.insert(
            "status",
            (
                FrameType::Response,
                serde_json::to_vec(&json!({"catalog_version":VERSION,
                    "trust":serde_json::from_slice::<Value>(sample!("upgraded-file")).unwrap()}))
                .unwrap(),
            ),
        );
        served.id = Some(UPGRADED.into());
    });
    trust.put(Some(sample!("upgraded-file")));
    let (ty, reply) = select(&harness).await;
    assert_eq!(ty, FrameType::Response, "{reply}");
    harness
        .credentials()
        .lock()
        .unwrap()
        .catalog_rebind_wake
        .notify_one();
    eventually("the id at the next poll", || all_loaded(&harness, UPGRADED)).await;
    let (ty, reply) = select(&harness).await;
    assert_eq!(ty, FrameType::Response, "{reply}");
    drop(refresh);
}

#[tokio::test]
async fn a_restart_during_a_withdrawal_with_model_catalog_down_still_refuses() {
    let mut world = World::loaded("catalog-trust-restart-withdrawn").await;
    world.refresh = None;
    drop(world.producer);
    let trust = restart(&world.harness);
    trust.put(Some(sample!("withdrawn-file")));
    assert_withdrawn(&select(&world.harness).await, "withdrawn", true);
    assert_withdrawn(&admit(&world.harness, "restarted").await, "withdrawn", true);
}

#[tokio::test]
async fn a_restart_during_an_ordinary_outage_changes_nothing() {
    let mut answers = Vec::new();
    for checked in [false, true] {
        let mut world = World::loaded("catalog-trust-restart-outage").await;
        world.refresh = None;
        drop(world.producer);
        if checked {
            restart(&world.harness).put(Some(sample!("verified-file")));
        } else {
            prepare_pick(&world.harness);
            world
                .harness
                .credentials()
                .lock()
                .unwrap()
                .restore_catalog_cursor(world.harness.store())
                .unwrap();
        }
        let admitted = admit(&world.harness, "outage").await;
        assert_eq!(admitted.0, FrameType::Response, "{}", admitted.1);
        assert_eq!(
            admitted.1["result"]["account"]["credential_id"],
            "release-key"
        );
        // Login-page rates live only in memory, so a selection after a restart
        // has always waited for Model Catalog. Its answer must not change.
        answers.push(select(&world.harness).await);
    }
    assert_eq!(answers[0], answers[1]);
    assert_eq!(answers[1].1["code"], "routing_not_ready");
}

#[tokio::test]
async fn a_stored_withdrawal_survives_a_restart_without_its_file() {
    let mut world = World::loaded("catalog-trust-restart-mark").await;
    world.trust.put(Some(sample!("withdrawn-file")));
    world.producer.set(|served| {
        served
            .raw
            .insert("status", (FrameType::Response, older_status()));
        served.id = None;
    });
    // The refused call wakes the loop, which stores what the call saw.
    assert_withdrawn(&select(&world.harness).await, "withdrawn", true);
    let store = world.harness.store().clone();
    eventually("the stored mark", || {
        store.fusiform_catalog_withdrawn().unwrap()
    })
    .await;
    world.refresh = None;

    let trust = restart(&world.harness);
    trust.put(None);
    let credentials = world.harness.credentials();
    credentials.lock().unwrap().connection_file_path = Some(world.producer.path.clone());
    assert_withdrawn(&select(&world.harness).await, "withdrawn", true);
    assert_withdrawn(&admit(&world.harness, "restarted").await, "withdrawn", true);
    // Nor does the refresh accept a catalog from a Model Catalog without trust.
    world.producer.set(|served| served.calls.clear());
    let refresh = world.producer.run_loop(&world.harness);
    eventually("the first cycle", || world.producer.count("status") >= 1).await;
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert_eq!(world.producer.count("page 1"), 0);
    assert!(credentials.lock().unwrap().catalog_snapshot.is_none());
    drop(refresh);

    // A verified status, still without a file, releases it for good.
    world.producer.set(|served| {
        served.raw.clear();
        served.id = Some(RECOVERED.into());
    });
    let _refresh = world.producer.run_loop(&world.harness);
    eventually("the recovered catalog", || {
        all_loaded(&world.harness, RECOVERED)
    })
    .await;
    trust.forget();
    world.expect_picks("released").await;
    eventually("the cleared mark", || {
        !store.fusiform_catalog_withdrawn().unwrap()
    })
    .await;
}

#[tokio::test]
async fn the_recorded_catalog_page_loads_under_its_id() {
    let harness = Harness::new("catalog-trust-recorded-page");
    prepare_pick(&harness);
    let trust = install_trust(&harness);
    trust.put(Some(sample!("verified-file")));
    let producer = Producer::start(&harness, Some(VERIFIED)).await;
    producer.set(|served| {
        served.raw.insert(
            "page 1",
            (FrameType::Response, sample!("catalog-get").to_vec()),
        );
    });
    let _refresh = producer.run_loop(&harness);
    eventually("the recorded page", || all_loaded(&harness, VERIFIED)).await;
    let cursor = harness.store().fusiform_catalog_cursor().unwrap().unwrap();
    assert_eq!(cursor.catalog_version, 1_797_886_658_450);
    assert_eq!(cursor.trust_id.as_deref(), Some(VERIFIED));
}

#[tokio::test]
async fn an_unreadable_entry_keeps_its_row_only_within_one_catalog() {
    let world = World::loaded("catalog-trust-retained").await;
    let present = || {
        let facts = world.harness.store().get_facts().unwrap();
        facts
            .iter()
            .any(|fact| format!("{}/{}", fact.provider_id, fact.model_id) == KEY)
    };
    assert!(present());
    let unreadable = |id: &str| {
        world.producer.set(|served| {
            served.id = Some(id.into());
            served.models[KEY] = json!({"existence":7});
            served.calls.clear();
        });
    };
    unreadable(VERIFIED);
    let credentials = world.harness.credentials();
    credentials.lock().unwrap().catalog_wake.notify_one();
    eventually("a re-read of the same catalog", || {
        world.producer.count("grades") >= 1
    })
    .await;
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert!(present(), "one unreadable entry must not remove its model");

    unreadable(RECOVERED);
    world.trust.put(Some(sample!("recovered-file")));
    assert_not_ready(
        &select(&world.harness).await,
        Some(("catalog_reloading", "wait")),
    );
    eventually("the new catalog", || all_loaded(&world.harness, RECOVERED)).await;
    assert!(!present(), "the withdrawn catalog's row outlived it");
}

#[tokio::test]
async fn a_withdrawn_refusal_of_any_read_counts_as_the_record_when_there_is_no_file() {
    for part in ["page 1", "grades", "plane", "prices", "separate prices"] {
        let world = World::loaded("catalog-trust-refusal").await;
        world.trust.put(None);
        world.producer.set(|served| {
            served.id = Some(RECOVERED.into());
            served
                .raw
                .insert("status", (FrameType::Response, older_status()));
            served.raw.insert(
                part.trim_start_matches("separate "),
                (FrameType::Error, sample!("withdrawn-catalog-get").to_vec()),
            );
        });
        let credentials = world.harness.credentials();
        if part == "separate prices" {
            let prices = crate::subscription_economics::fetch_plan_prices(
                &world.producer.path,
                &credentials,
            )
            .await;
            assert_eq!(prices, None);
            world.wake();
        } else {
            credentials.lock().unwrap().catalog_wake.notify_one();
        }
        let store = world.harness.store();
        eventually(part, || store.fusiform_catalog_withdrawn().unwrap()).await;
        world.trust.forget();
        assert_withdrawn(&select(&world.harness).await, "withdrawn", true);
        assert!(all_loaded(&world.harness, VERIFIED), "{part}");
    }
}

#[tokio::test]
async fn the_trust_file_is_never_read_on_a_runtime_worker() {
    // This test's runtime has one worker, which is this thread.
    let world = World::loaded("catalog-trust-threads").await;
    let credentials = world.harness.credentials();
    world.expect_picks("verified").await;

    world
        .producer
        .set(|served| served.id = Some(RECOVERED.into()));
    world.trust.put(Some(sample!("recovered-file")));
    assert_not_ready(
        &select(&world.harness).await,
        Some(("catalog_reloading", "wait")),
    );
    eventually("the recovered catalog", || {
        all_loaded(&world.harness, RECOVERED)
    })
    .await;
    let prices = json!({"prices":[],"trust_id":RECOVERED});
    crate::catalog_trust::publish_plan_prices(&credentials, &prices).await;

    // Health while the last reading is too old to reuse, then a refused read.
    world.trust.forget();
    crate::tests::health_report_for_with_credentials(crate::QuotaCache::default(), &credentials)
        .await;
    world.trust.put(None);
    // A verified status would end the withdrawal again, within the same cycle
    // that stores it.
    world.producer.set(|served| {
        served
            .raw
            .insert("status", (FrameType::Response, older_status()));
    });
    crate::catalog_trust::note_refusal(&credentials, "catalog_withdrawn").await;
    assert_withdrawn(&select(&world.harness).await, "withdrawn", true);
    let store = world.harness.store();
    eventually("the stored mark", || {
        store.fusiform_catalog_withdrawn().unwrap()
    })
    .await;
    assert_eq!(world.trust.read_here(), (true, false));
}
