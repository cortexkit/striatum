use super::*;

#[test]
fn billing_evidence_reads_cleared_credential_and_pool_rows_after_reopen() {
    use striatum_core::route_state_store::CredentialRefusal;

    for queued in [false, true] {
        let scratch = cortexkit_test_support::ScratchDir::new("billing-block-evidence");
        let descriptor = crate::dev_descriptor(
            "billing-block-evidence",
            scratch.path().join("state.db").to_string_lossy(),
        );
        let now = crate::now_ms();
        let store = crate::SqliteRouteStateStore::open(&descriptor).unwrap();
        let write = move |tx: &crate::AccountTx<'_>| {
            tx.record_credential_refusal(
                &CredentialRefusal {
                    provider_id: "provider-a".into(),
                    credential_id: "key-a".into(),
                    code: "billing_exhausted".into(),
                },
                Some("old-key-listing"),
                None,
                now,
            )?;
            tx.pool_wall(
                "provider-b",
                "key-b",
                crate::PoolWallKind::Billing,
                now + 60_000,
                "billing_exhausted",
                now,
                Some("old-pool-listing"),
            )?;
            tx.clear_blocks_for_login("key-a", &[], now + 1)?;
            tx.clear_blocks_for_login("key-b", &[], now + 2)?;
            Ok(())
        };
        if queued {
            store
                .account_command(crate::AccountCommandKind::Repair, write)
                .unwrap();
        } else {
            store.account_transaction(write).unwrap();
        }
        drop(store);

        let store = crate::SqliteRouteStateStore::open(&descriptor).unwrap();
        let blocks = store.account_read(|tx| tx.load_block_state()).unwrap();
        assert!(blocks
            .clock("credential", r#"["provider-a","key-a"]"#)
            .is_none());
        assert!(blocks
            .clock("pool_billing", r#"["provider-b","key-b"]"#)
            .is_none());
        assert_eq!(
            blocks.billing_refusal_evidence("credential", "provider-a", "key-a"),
            Some((now, Some(now + 1), Some("old-key-listing")))
        );
        assert_eq!(
            blocks.billing_refusal_evidence("pool_billing", "provider-b", "key-b"),
            Some((now, Some(now + 2), Some("old-pool-listing")))
        );
        assert_eq!(
            blocks.billing_refusal_evidence("credential", "provider-a", "key-missing"),
            None
        );
        assert_eq!(
            blocks.billing_refusal_evidence("pool_rate", "provider-b", "key-b"),
            None
        );
    }
}

#[test]
fn billing_evidence_follows_reactivation_rollback_and_pruning() {
    use striatum_core::route_state_store::CredentialRefusal;

    const PROVIDER: &str = "provider-a";
    const KEY: &str = "key-a";
    let rig = native_rig("billing-evidence-publish");
    let now = crate::now_ms();
    let refusal = CredentialRefusal {
        provider_id: PROVIDER.into(),
        credential_id: KEY.into(),
        code: "billing_exhausted".into(),
    };
    rig.store
        .record_credential_entitlement_fence(&refusal, Some("old-listing"), now)
        .unwrap();
    rig.store.clear_blocks_for_login(KEY, &[], now + 1).unwrap();
    assert_eq!(
        rig.published()
            .billing_refusal_evidence("credential", PROVIDER, KEY),
        Some((now, Some(now + 1), Some("old-listing")))
    );

    rig.store
        .account_command(crate::AccountCommandKind::Repair, move |tx| {
            tx.record_credential_refusal(&refusal, Some("replacement"), None, now + 2)?;
            assert_eq!(
                tx.working_blocks()?
                    .unwrap()
                    .billing_refusal_evidence("credential", PROVIDER, KEY),
                Some((now + 2, None, Some("replacement")))
            );
            tx.clear_blocks_for_login(KEY, &[], now + 3)?;
            assert_eq!(
                tx.working_blocks()?
                    .unwrap()
                    .billing_refusal_evidence("credential", PROVIDER, KEY),
                Some((now + 2, Some(now + 3), Some("replacement")))
            );
            Ok(())
        })
        .unwrap();
    assert_eq!(rig.published(), rig.fresh());

    let rolled_back: striatum_core::RouteStateResult<()> =
        rig.store
            .account_command(crate::AccountCommandKind::Maintenance, move |tx| {
                assert_eq!(tx.prune_retired_fence_origins(now + 4, 16)?, 1);
                assert!(tx
                    .working_blocks()?
                    .unwrap()
                    .billing_refusal_evidence("credential", PROVIDER, KEY)
                    .is_none());
                Err(crate::err("test rollback after pruning"))
            });
    assert!(rolled_back
        .unwrap_err()
        .to_string()
        .contains("test rollback after pruning"));
    assert_eq!(
        rig.published()
            .billing_refusal_evidence("credential", PROVIDER, KEY),
        Some((now + 2, Some(now + 3), Some("replacement")))
    );
    assert_eq!(
        rig.store.prune_retired_fence_origins(now + 4, 16).unwrap(),
        1
    );
    assert!(rig
        .published()
        .billing_refusal_evidence("credential", PROVIDER, KEY)
        .is_none());
    assert_eq!(rig.published(), rig.fresh());
}

pub(super) fn native_rig(name: &str) -> crate::block_state::tests::Rig {
    let rig = crate::block_state::tests::rig_before_block_migration(name);
    rig.store
        .with_writer_for_test(|conn| {
            block_storage::install_migration_function(conn)?;
            conn.execute_batch(block_storage::MIGRATION)
        })
        .unwrap();
    rig.reload();
    rig
}

#[test]
fn credential_writers_preserve_priority_fingerprint_claim_and_class_after_reload() {
    let rig = native_rig("native-credential-writers");
    let now = crate::now_ms();
    let refusal = |code: &str| striatum_core::route_state_store::CredentialRefusal {
        provider_id: "credential-provider".into(),
        credential_id: "credential".into(),
        code: code.into(),
    };
    rig.store
        .record_credential_entitlement_fence(&refusal("signed_out"), None, now)
        .unwrap();
    rig.store
        .adopt_credential_entitlement_fingerprint("credential", "signed-vault")
        .unwrap();
    assert_eq!(rig.published(), rig.fresh());
    let signed = rig
        .published()
        .entitlement_fence("credential-provider", "credential")
        .unwrap();
    assert_eq!(signed.listing_fingerprint.as_deref(), Some("signed-vault"));
    // A real refusal replaces sign-in evidence and its fingerprint, but the
    // report-ordering timestamp does not move backwards with a delayed report.
    rig.store
        .record_credential_entitlement_fence(
            &refusal("ENTITLEMENT_ERROR"),
            Some("active-vault"),
            now - 100,
        )
        .unwrap();
    let fence = rig
        .published()
        .entitlement_fence("credential-provider", "credential")
        .unwrap();
    assert_eq!(fence.code, "ENTITLEMENT_ERROR");
    assert_eq!(fence.observed_at_ms, now);
    assert_eq!(fence.listing_fingerprint.as_deref(), Some("active-vault"));
    assert_eq!(rig.published(), rig.fresh());
    let probe_at = now + 900_000;
    rig.store
        .account_command(crate::AccountCommandKind::Maintenance, move |tx| {
            assert!(tx.classify_credential_quota("credential-provider", "credential", true)?);
            let origins = tx.current_blocks()?.fence_rechecks(probe_at)?;
            assert_eq!(origins.len(), 1);
            assert!(tx.grant_fence_rechecks(&origins, probe_at, Some("credential-owner"))?);
            Ok(())
        })
        .unwrap();
    let claimed = rig.published();
    let (clock, _) = claimed
        .clock("credential", "[\"credential-provider\",\"credential\"]")
        .unwrap();
    assert!(clock.classified && clock.lifetime == striatum_core::blocks::LifetimeClass::Quota);
    assert_eq!(clock.claim_owner.as_deref(), Some("credential-owner"));
    // A lower-priority sign-in report must not postpone or reclassify an
    // independently refused credential, nor take its claimed probe away.
    rig.store
        .record_credential_entitlement_fence(
            &refusal("signed_out"),
            Some("unusable-vault"),
            now + 100,
        )
        .unwrap();
    assert_eq!(rig.published(), claimed);
    assert_eq!(rig.published(), rig.fresh());
    rig.store
        .account_command(crate::AccountCommandKind::Maintenance, move |tx| {
            tx.update_signed_out_fingerprint(&signed, "stale-sign-in")?;
            Ok(())
        })
        .unwrap();
    assert_eq!(
        rig.published(),
        claimed,
        "a stale sign-in CAS cannot change the typed fingerprint"
    );
    let unchanged = rig
        .store
        .clear_credential_entitlement_fences("credential", Some("stale-sign-in"))
        .unwrap();
    assert_eq!(unchanged, 0);
    assert_eq!(rig.published(), rig.fresh());
    let removed = rig
        .store
        .clear_blocks_for_login("credential", &[], now)
        .unwrap();
    assert_eq!(
        removed,
        vec![crate::ClearedBlock {
            kind: striatum_core::blocks::Kind::Credential,
            provider: fence.provider_id,
            model: None,
            code: Some(fence.code),
        }]
    );
    assert!(rig.published().entitlement_fences().is_empty());
    assert_eq!(rig.published(), rig.fresh());
}

/// A login's API key can be out of balance, its account at a limit, and one
/// model or one size of request refused. A person who asks for a new try
/// doesn't know which of them it is.
#[test]
fn a_persons_clear_of_a_login_ends_every_block_that_concerns_it() {
    let scratch = cortexkit_test_support::ScratchDir::new("clear-login");
    let now = crate::now_ms();
    let store =
        crate::legacy_fixture_inputs::migrated_parity_store(&scratch.path().join("state.db"), now);
    let accounts = [("cpu-provider-0".to_owned(), "account-0".to_owned())];
    let standing = || {
        store
            .with_reader_for_test(|conn| {
                conn.prepare(&format!(
                    "SELECT DISTINCT kind FROM block WHERE {} ORDER BY kind",
                    block_storage::HELD_SQL
                ))?
                .query_map([], |row| row.get::<_, String>(0))?
                .collect::<rusqlite::Result<Vec<_>>>()
            })
            .unwrap()
    };
    assert_eq!(standing().len(), striatum_core::blocks::SOURCE_KINDS.len());
    let other = [("cpu-provider-1".to_owned(), "account-0".to_owned())];
    assert!(store
        .clear_blocks_for_login("oauth:cpu-1", &other, now)
        .unwrap()
        .is_empty());
    assert_eq!(standing().len(), striatum_core::blocks::SOURCE_KINDS.len());

    let cleared = store
        .clear_blocks_for_login("oauth:cpu-0", &accounts, now)
        .unwrap();
    assert_eq!(
        cleared
            .iter()
            .map(|block| block.kind.name())
            .collect::<Vec<_>>(),
        [
            "account",
            "account",
            "account_route",
            "credential",
            "non_quota_route",
            "non_quota_size",
            "observation",
            "pool_billing",
            "pool_rate",
            "size",
            "transient_route",
        ]
    );
    // What is left doesn't concern the login: a provider's or a model's own
    // refusals, and one job that couldn't use the login.
    assert_eq!(standing(), ["failure", "principal", "provider", "route"]);
    assert!(store
        .clear_blocks_for_login("oauth:cpu-0", &accounts, now)
        .unwrap()
        .is_empty());
}
