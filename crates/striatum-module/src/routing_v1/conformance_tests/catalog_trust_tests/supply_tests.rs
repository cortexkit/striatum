use super::*;
use crate::preferences_changed::tests::Hints;

const NEW_KEY: &str = "release-vendor/later-model";

async fn loaded_with_supply(label: &str) -> (World, Hints) {
    let hints = Hints::start().await;
    let harness = Harness::new(label);
    prepare_pick(&harness);
    harness.edit_config(|cfg| {
        cfg["runners"] = json!([{"module":RUNNER,"routes":[KEY, NEW_KEY]}]);
    });
    let trust = install_trust(&harness);
    trust.put(Some(sample!("verified-file")));
    let producer = Producer::start(&harness, Some(VERIFIED)).await;
    let refresh = Some(producer.run_loop_with_supply(&harness, hints.wake()));
    eventually("initial catalog cycle closed", || {
        producer.served.lock().unwrap().closed > 0
    })
    .await;
    assert!(all_loaded(&harness, VERIFIED));
    (
        World {
            harness,
            producer,
            trust,
            refresh,
        },
        hints,
    )
}

#[tokio::test]
async fn supply_new_catalog_model_wakes_after_select_can_pick_it() {
    let (world, mut hints) = loaded_with_supply("supply-new-model").await;
    hints.none().await;
    let mut request = select_request();
    request["pin"] = json!(NEW_KEY);
    let caller = world.harness.bind(reserved("release-owner"), None).await;
    assert_eq!(
        caller.call("route.select", &request).await.0,
        FrameType::Error
    );

    world.producer.set(|served| {
        let rows = served.models.as_object_mut().unwrap();
        rows.remove("release-vendor/second-model").unwrap();
        rows.insert(NEW_KEY.into(), rows[KEY].clone());
    });
    world
        .harness
        .credentials()
        .lock()
        .unwrap()
        .catalog_wake
        .notify_one();
    hints.next("a new catalog model").await;
    let (ty, reply) = caller.call("route.select", &request).await;
    assert_eq!(ty, FrameType::Response, "{reply}");
    hints.none().await;
}

#[tokio::test]
async fn supply_catalog_return_seen_only_by_a_request_wakes_after_both_calls_work() {
    let (world, mut hints) = loaded_with_supply("supply-catalog-return").await;
    world.expect_picks("before-withdrawal").await;
    hints.none().await;

    // Keep the poll in an in-flight status call while the request sees the
    // withdrawal. The loop never reads the withdrawn file or status itself.
    let (reached, release) = (Arc::new(Semaphore::new(0)), Arc::new(Semaphore::new(0)));
    world
        .producer
        .set(|served| served.hold = Some(("status", reached.clone(), release.clone())));
    world.wake();
    tokio::time::timeout(Duration::from_secs(5), reached.acquire())
        .await
        .unwrap()
        .unwrap()
        .forget();
    world.trust.put(Some(sample!("withdrawn-file")));
    assert_withdrawn(&select(&world.harness).await, "withdrawn", true);
    assert!(!world.harness.store().fusiform_catalog_withdrawn().unwrap());
    hints.none().await;

    world.trust.put(Some(sample!("recovered-file")));
    world.producer.set(|served| {
        served.id = Some(RECOVERED.into());
        served.hold = None;
    });
    release.add_permits(1);
    world
        .harness
        .credentials()
        .lock()
        .unwrap()
        .catalog_wake
        .notify_one();
    hints.next("a returned catalog with unchanged models").await;
    world.expect_picks("after-return").await;
    hints.none().await;
}
