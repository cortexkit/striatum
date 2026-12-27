use crate::routing_v1::request_cpu_bench as bench;
use std::collections::{BTreeMap, BTreeSet};
use striatum_store::{dev_descriptor, FenceRecheck, SqliteRouteStateStore};

pub(super) struct FixtureDomain {
    pub(super) times: BTreeSet<i64>,
    pub(super) identities: Vec<[String; 4]>,
}

fn canonical(rows: Vec<FenceRecheck>) -> BTreeMap<(String, String), FenceRecheck> {
    rows.into_iter()
        .map(|mut row| {
            row.cleared_models.sort();
            ((row.kind.clone(), row.origin_key.clone()), row)
        })
        .collect()
}

fn assert_typed_route_state(store: &SqliteRouteStateStore) {
    let rows = store
        .with_reader_for_test(|conn| {
            conn.prepare(
                "SELECT route_key,capacity_key,provider_id,model_id,variant,spelling_only,identity_key,scope_provider
                 FROM model_route_state WHERE route_key IN ('parity/route','parity/quarantined')
                 ORDER BY route_key",
            )?
            .query_map([], |row| {
                Ok((
                    row.get::<_, String>(0)?,
                    row.get::<_, String>(1)?,
                    row.get::<_, String>(2)?,
                    row.get::<_, String>(3)?,
                    row.get::<_, Option<String>>(4)?,
                    row.get::<_, bool>(5)?,
                    row.get::<_, String>(6)?,
                    row.get::<_, Option<String>>(7)?,
                ))
            })?
            .collect::<rusqlite::Result<Vec<_>>>()
        })
        .unwrap();
    assert_eq!(
        rows,
        ["quarantined", "route"].map(|model| (
            format!("parity/{model}"),
            format!("parity/{model}"),
            "parity".into(),
            model.into(),
            None,
            false,
            serde_json::json!(["parity", model, null]).to_string(),
            Some("parity".into()),
        )),
        "migration derives typed route state from the archived route/capacity pair"
    );
}

fn sweep_identities(
    original: &BTreeSet<[String; 4]>,
    latest: Vec<[String; 4]>,
) -> Vec<[String; 4]> {
    // Rebuild each provider's product so an archived model is tested with
    // benchmark accounts and credentials as well as its original coordinates.
    let mut scopes = BTreeMap::<_, [BTreeSet<_>; 3]>::new();
    for [provider, account, credential, model] in original.iter().chain(&latest) {
        for (axis, value) in scopes
            .entry(provider)
            .or_default()
            .iter_mut()
            .zip([account, credential, model])
        {
            axis.insert(value);
        }
    }
    let mut identities = BTreeSet::new();
    for (provider, [accounts, credentials, models]) in scopes {
        for account in accounts {
            for &credential in &credentials {
                for &model in &models {
                    identities.insert([
                        provider.clone(),
                        account.clone(),
                        credential.clone(),
                        model.clone(),
                    ]);
                }
            }
        }
    }
    assert!(
        original
            .iter()
            .chain(&latest)
            .all(|id| identities.contains(id)),
        "the combined sweep tests every archived and native identity"
    );
    identities.into_iter().collect()
}

/// The old SQL fixture supplies the expected effective rows and full coverage
/// before registered migration. The benchmark keeps its own unrelated state.
pub(super) fn seed(fixture: &bench::RequestFixture, now: i64) -> FixtureDomain {
    let owner = "class-parity-migration-bridge";
    let scratch = cortexkit_test_support::ScratchDir::new(owner);
    let descriptor = dev_descriptor(owner, scratch.path().join("state.db").to_string_lossy());
    let source = SqliteRouteStateStore::open_at_version_for_test(&descriptor, 95).unwrap();
    source.seed_block_parity_fixture_for_test(now);
    source.assert_block_parity_fixture_coverage_for_test(now);
    let expected = canonical(source.effective_blocks_oracle_for_test(now).unwrap());
    let times = source.block_parity_times(now).unwrap();
    let identities = source.block_parity_identities().unwrap();
    assert_eq!(
        expected.len(),
        15,
        "the complete old fixture has two account origins and thirteen other kinds"
    );
    drop(source);
    let source = SqliteRouteStateStore::open_at_version_for_test(&descriptor, 96).unwrap();
    let actual = canonical(source.effective_blocks_oracle_for_test(now).unwrap());
    assert_eq!(actual,expected,"independent scalar SQL after registered095->096 migration must equal the captured pre096effective rows");
    let native_times: BTreeSet<_> = source
        .block_parity_times(now)
        .unwrap()
        .into_iter()
        .collect();
    assert!(
        times.iter().all(|at| native_times.contains(at)),
        "the native boundary domain retains every old fixture time"
    );
    let native_ids: BTreeSet<_> = source
        .block_parity_identities()
        .unwrap()
        .into_iter()
        .collect();
    assert!(
        identities.iter().all(|id| native_ids.contains(id)),
        "the native identity domain retains every old fixture scope"
    );
    let active = cortexkit_test_support::ScratchDir::new("class-parity-active-bridge");
    let active_descriptor = dev_descriptor(owner, active.path().join("state.db").to_string_lossy());
    let source = source
        .open_active_block_fixture_for_test(&active_descriptor)
        .unwrap();
    assert_typed_route_state(&source);
    // The old route/failure scopes disagree with the typed route state, so
    // their active origins must keep the original spelling keys and scopes.
    assert_eq!(
        canonical(source.effective_blocks_oracle_for_test(now).unwrap()),
        expected,
        "the latest scalar SQL preserves the archived effective rows"
    );

    let store = fixture.store();
    store.import_native_block_fixture_for_test(&source).unwrap();
    assert_typed_route_state(store);
    let loaded = store.load_blocks(now).unwrap();
    for (reader, rows) in [
        (
            "scalar SQL",
            store.effective_blocks_oracle_for_test(now).unwrap(),
        ),
        (
            "native loader",
            loaded.blocks.iter().map(FenceRecheck::from).collect(),
        ),
    ] {
        let imported = canonical(rows);
        for (key, row) in &expected {
            assert_eq!(
                imported.get(key),
                Some(row),
                "the captured native fixture retains {key:?} beside benchmark state in {reader}"
            );
        }
    }
    let kinds: BTreeSet<_> = loaded.blocks.iter().map(|row| row.kind.as_str()).collect();
    assert_eq!(
        kinds,
        striatum_core::blocks::SOURCE_KINDS.into_iter().collect(),
        "the actual native loader still sees all fourteen source kinds"
    );
    println!("full-context migration bridge: {} captured effective rows,{} preserved boundary times,{} preserved identities,all fourteen native source kinds",expected.len(),times.len(),identities.len());

    let latest_times: BTreeSet<_> = store.block_parity_times(now).unwrap().into_iter().collect();
    assert!(
        times.iter().all(|at| latest_times.contains(at)),
        "the latest tables retain every old fixture time"
    );
    FixtureDomain {
        times: native_times.union(&latest_times).copied().collect(),
        identities: sweep_identities(&native_ids, store.block_parity_identities().unwrap()),
    }
}
