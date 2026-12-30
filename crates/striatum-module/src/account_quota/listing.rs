//! Persist the vault's non-secret wire metadata, not resolved credentials.

use cortexkit_claustrum_client::{
    decode_list_scoped_reply, ChargeBasis, ChargeBasisSource, ListedCredential, ListedGitHubApp,
    ScopedCredentialListing,
};
use serde_json::{json, Value};
use std::collections::BTreeMap;

pub(super) fn restore_complete_listing(
    row: &striatum_store::PersistedVaultRoster,
) -> Option<ScopedCredentialListing> {
    let roster = serde_json::from_str::<Value>(&row.roster_json).ok()?;
    let listing = decode_list_scoped_reply(json!({"result": roster.get("listing")?})).ok()?;
    (listing.view == row.view
        && listing.undecodable_credentials.is_empty()
        && listing.undecodable_grants.is_empty())
    .then_some(listing)
}

// The client listing types do not implement serde. Keep the published wire shape
// so restoration uses the client's row validation rather than a second decoder.
// A split workspace's sign-ins are stored under the vault's own account id with
// their person, so a restart derives the same seat keys from the same rows.
pub(super) fn encode_with_orgs(
    listing: &ScopedCredentialListing,
    orgs: &BTreeMap<String, String>,
    seats: &crate::seat_accounts::SeatAccounts,
) -> Value {
    json!({
        "view": listing.view,
        "credentials": listing.credentials.iter()
            .map(|row| encode_row(row, orgs, seats))
            .collect::<Vec<_>>(),
        "grant_tuples": listing.grant_tuples.iter().map(|grant| json!({
            "selector_kind": grant.selector_kind, "selector": grant.selector,
            "operation": grant.operation,
        })).collect::<Vec<_>>(),
        "undecodable_credentials": listing.undecodable_credentials,
        "undecodable_grants": listing.undecodable_grants,
    })
}

/// Names every field of the client's row, so that this stops compiling when the
/// client adds one. A field left out here comes back as "unknown" after a
/// restart, and the vault's unchanged list then never corrects it. Save the new
/// field and raise [`LISTING_FORMAT`].
fn encode_row(
    row: &ListedCredential,
    orgs: &BTreeMap<String, String>,
    seats: &crate::seat_accounts::SeatAccounts,
) -> Value {
    let ListedCredential {
        provider,
        fusiform_provider_id,
        hosts,
        resource,
        scopes,
        incarnation,
        plan_tier_observed_at_ms,
        plan_tier_since_ms,
        token_ends_at_ms,
        signed_in_at_ms,
        shared_copy,
        id,
        same_key,
        categories,
        credential_type,
        serves,
        provider_ids,
        auth_method,
        refresh_adapter,
        state,
        record_version,
        operations,
        account_id,
        email,
        org_name,
        // Rows of one credential can disagree; `orgs` holds the settled value.
        org_id: _,
        // Every reader goes through `listed_person_id`.
        person_id: _,
        plan_tier,
        plan_tier_source,
        charge_basis,
        charge_basis_source,
        charge_allowance,
        condition,
        github_app,
    } = row;
    let mut value = json!({
        "id": id, "categories": categories, "type": credential_type,
        "serves": serves, "provider_ids": provider_ids,
        "auth_method": auth_method, "refresh_adapter": refresh_adapter,
        "state": state, "record_version": record_version,
        "operations": operations,
        "account_id": account_id.as_deref().map(|id| seats.vault_account(id)),
        "email": email, "org_name": org_name, "plan_tier": plan_tier,
        "plan_tier_source": plan_tier_source,
    });
    for (name, known) in [
        ("condition", condition.as_ref().map(condition_json)),
        ("org_id", orgs.get(id).map(|org| json!(org))),
        ("incarnation", incarnation.as_ref().map(|it| json!(it))),
        (
            "person_id",
            crate::seat_accounts::listed_person_id(row).map(|it| json!(it)),
        ),
        ("charge_basis", charge_basis_name(*charge_basis)),
        (
            "charge_basis_source",
            charge_basis_source_name(*charge_basis_source),
        ),
        ("provider", provider.as_ref().map(|it| json!(it))),
        (
            "fusiform_provider_id",
            fusiform_provider_id.as_ref().map(|it| json!(it)),
        ),
        ("hosts", hosts.as_ref().map(|it| json!(it))),
        ("resource", resource.as_ref().map(|it| json!(it))),
        ("scopes", scopes.as_ref().map(|it| json!(it))),
        (
            "plan_tier_observed_at_ms",
            plan_tier_observed_at_ms.map(|at| json!(at)),
        ),
        ("plan_tier_since_ms", plan_tier_since_ms.map(|at| json!(at))),
        ("token_ends_at_ms", token_ends_at_ms.map(|at| json!(at))),
        ("signed_in_at_ms", signed_in_at_ms.map(|at| json!(at))),
        ("shared_copy", shared_copy.map(|it| json!(it))),
        ("same_key", same_key.as_ref().map(|it| json!(it))),
        (
            "charge_allowance",
            charge_allowance
                .as_ref()
                .map(|allowance| json!({"amount": allowance.amount, "unit": allowance.unit})),
        ),
        ("github_app", github_app.as_ref().map(github_app_json)),
    ] {
        if let Some(known) = known {
            value[name] = known;
        }
    }
    value
}

fn charge_basis_name(basis: ChargeBasis) -> Option<Value> {
    match basis {
        ChargeBasis::MeteredApi => Some(json!("metered_api")),
        ChargeBasis::SubscriptionIncluded => Some(json!("subscription_included")),
        ChargeBasis::Unknown => None,
    }
}

fn charge_basis_source_name(source: ChargeBasisSource) -> Option<Value> {
    match source {
        ChargeBasisSource::Override => Some(json!("override")),
        ChargeBasisSource::Plan => Some(json!("plan")),
        ChargeBasisSource::Method => Some(json!("method")),
        ChargeBasisSource::Unknown => None,
    }
}

fn github_app_json(app: &ListedGitHubApp) -> Value {
    let ListedGitHubApp {
        app_id,
        slug,
        created_by,
        created_at_ms,
        agent,
    } = app;
    let mut value = json!({"app_id": app_id, "slug": slug});
    if let Some(created_by) = created_by {
        value["created_by"] = json!(created_by);
    }
    if let Some(created_at_ms) = created_at_ms {
        value["created_at_ms"] = json!(created_at_ms);
    }
    if let Some(agent) = agent {
        value["agent"] = json!(agent);
    }
    value
}

pub(crate) fn condition_json(
    condition: &cortexkit_claustrum_client::ListedCredentialCondition,
) -> Value {
    json!({"reason": condition.reason, "since_ms": condition.since_ms})
}

pub(super) fn persisted_view(row: striatum_store::PersistedVaultRoster) -> Option<String> {
    let roster: Value = serde_json::from_str(&row.roster_json).ok()?;
    complete(&roster).then_some(row.view)
}

/// The set of row fields a saved listing holds. Raise it whenever
/// [`encode_row`] saves another one, or listings saved before would keep
/// passing for complete.
const LISTING_FORMAT: u64 = 4;

/// What versions before [`LISTING_FORMAT`] look for instead of it.
const OLDER_MARKS: [&str; 3] = [
    "listing_includes_conditions",
    "listing_includes_org_ids",
    "listing_includes_incarnation",
];

pub(super) fn mark_complete(roster: &mut Value) {
    roster["listing_format"] = json!(LISTING_FORMAT);
    for mark in OLDER_MARKS {
        roster[mark] = json!(true);
    }
}

/// Whether the snapshot holds everything this version reads from a listing. An
/// older router may have saved the same view without listing metadata it did
/// not yet understand, or without a whole entry that it couldn't decode. The
/// first live read then replaces that snapshot.
fn complete(roster: &Value) -> bool {
    let listing = &roster["listing"];
    listing.is_object()
        && roster["listing_format"] == LISTING_FORMAT
        && OLDER_MARKS.iter().all(|mark| roster[mark] == true)
        && ["undecodable_credentials", "undecodable_grants"]
            .iter()
            .all(|key| listing[key].as_array().is_none_or(Vec::is_empty))
}

#[cfg(test)]
pub(crate) fn restore_credential_listing(
    store: &striatum_store::SqliteRouteStateStore,
    credentials: &mut crate::BrocaCredentials,
) {
    restore_credential_listing_from(store.account_vault_roster(), credentials);
}

pub(crate) fn restore_credential_listing_from(
    read: striatum_core::RouteStateResult<Option<striatum_store::PersistedVaultRoster>>,
    credentials: &mut crate::BrocaCredentials,
) {
    let row = match read {
        Ok(Some(row)) => row,
        Ok(None) => return,
        Err(error) => {
            tracing::warn!(%error, "persisted credential listing unreadable");
            return;
        }
    };
    let Ok(roster) = serde_json::from_str::<Value>(&row.roster_json) else {
        return;
    };
    // Identity-only snapshots from older routers cannot establish API-key membership.
    let Some(value) = roster.get("listing") else {
        return;
    };
    match decode_list_scoped_reply(json!({"result": value})) {
        Ok(mut listing) if listing.view == row.view => {
            // Corrupt persisted rows must not turn a partial decode into an
            // authoritative empty roster and a false sign-in refusal.
            if !listing.undecodable_credentials.is_empty() || !listing.undecodable_grants.is_empty()
            {
                tracing::warn!(
                    "persisted credential listing has malformed rows; awaiting a live listing"
                );
                return;
            }
            for (key, errors) in [
                (
                    "undecodable_credentials",
                    &mut listing.undecodable_credentials,
                ),
                ("undecodable_grants", &mut listing.undecodable_grants),
            ] {
                errors.extend(
                    value[key]
                        .as_array()
                        .into_iter()
                        .flatten()
                        .filter_map(Value::as_str)
                        .map(str::to_owned),
                );
            }
            credentials.apply_listing(&listing, row.fetched_at.max(0) as u64);
            credentials.note_restored(crate::now_ms());
            if !complete(&roster) {
                credentials.reread_listing();
            }
        }
        _ => tracing::warn!("persisted credential listing invalid; awaiting a live listing"),
    }
}

#[cfg(test)]
mod tests {
    use super::super::SharedAccountQuota;
    use super::*;

    fn encode(listing: &ScopedCredentialListing) -> Value {
        encode_with_orgs(
            listing,
            &super::super::credential_orgs(listing),
            &Default::default(),
        )
    }

    #[test]
    fn login_condition_producer_replies_decode_and_preserve_the_condition() {
        // Claustrum's list_scoped replies, not its connector or peer rows.
        let vectors: Value = serde_json::from_str(include_str!(
            "../../fixtures/claustrum-list-scoped-conditions.json"
        ))
        .unwrap();
        for (case, tier) in [
            ("listing_condition", None),
            ("listing_condition_with_plan_tier", Some("pro")),
            ("listing_unconditioned", None),
        ] {
            let decoded = decode_list_scoped_reply(vectors[case].clone()).unwrap();
            assert!(decoded.undecodable_credentials.is_empty(), "{case}");
            assert_eq!(decoded.credentials.len(), 1, "{case}");
            let row = &decoded.credentials[0];
            assert_eq!(row.id, "oauth:antigravity:condition-fixture");
            assert_eq!(row.plan_tier.as_deref(), tier, "{case}");
            assert_eq!(
                encode(&decoded)["credentials"][0].get("condition"),
                vectors[case]["result"]["credentials"][0].get("condition"),
                "{case}"
            );
        }
    }

    #[test]
    fn login_condition_first_live_listing_replaces_an_old_snapshot_with_the_same_view() {
        let listing = ScopedCredentialListing {
            view: "same-digest".into(),
            ..Default::default()
        };
        let row = super::super::apply_roster_listing(&mut Default::default(), &listing, 1).unwrap();
        let mut old_row = row.clone();
        let mut old_wire: Value = serde_json::from_str(&row.roster_json).unwrap();
        old_wire
            .as_object_mut()
            .unwrap()
            .remove("listing_includes_conditions");
        old_row.roster_json = old_wire.to_string();
        assert_eq!(persisted_view(row).as_deref(), Some("same-digest"));
        assert_eq!(persisted_view(old_row), None);
    }

    /// One login with a value in every field the client decodes.
    fn full_row() -> Value {
        json!({
            "id": "apikey:example-plan", "categories": ["llm-provider", "web-search"],
            "type": "apikey", "serves": ["example"], "provider_ids": ["example-plan"],
            "auth_method": "apikey", "refresh_adapter": "example", "state": "active",
            "record_version": 3, "operations": ["get", "list"], "account_id": "account-1",
            "email": "person@example.com", "org_name": "Example", "org_id": "org-1",
            "person_id": "person-1", "plan_tier": "free", "plan_tier_source": "operator",
            "plan_tier_observed_at_ms": 1_800_000_000_000_i64,
            "plan_tier_since_ms": 1_800_000_000_001_i64,
            "token_ends_at_ms": 1_800_000_000_002_i64,
            "signed_in_at_ms": 1_800_000_000_003_i64,
            "shared_copy": true, "same_key": "00000000000000000000000000000002",
            "charge_basis": "subscription_included", "charge_basis_source": "override",
            "charge_allowance": {"amount": "100.50", "unit": "request"},
            "condition": {"reason": "needs_reauth", "since_ms": 1_800_000_000_003_i64},
            "incarnation": "00000000000000000000000000000001",
            "provider": "example", "fusiform_provider_id": "example-plan",
            "hosts": ["api.example.com"], "resource": "https://mcp.example.com",
            "scopes": ["read"],
            "github_app": {"app_id": "1", "slug": "example", "created_by": "vault",
                "created_at_ms": 1_800_000_000_004_i64, "agent": "agent_example"}
        })
    }

    fn listing_of(row: Value) -> ScopedCredentialListing {
        let reply = json!({"result": {"view": "same-digest", "credentials": [row],
            "grant_tuples": []}});
        let listing = decode_list_scoped_reply(reply).unwrap();
        assert_eq!(listing.undecodable_credentials, Vec::<String>::new());
        listing
    }

    #[test]
    fn every_field_of_a_login_survives_a_restart() {
        let listing = listing_of(full_row());
        let default = format!("{:?}", ListedCredential::default());
        for field in format!("{:?}", listing.credentials[0]).split(", ") {
            assert!(
                !field.ends_with(": None"),
                "{field} is not filled in this test's row; the empty row is {default}"
            );
        }
        let saved = encode(&listing);
        assert_eq!(saved["credentials"], json!([full_row()]));
        let restored = decode_list_scoped_reply(json!({ "result": saved })).unwrap();
        assert_eq!(restored.credentials, listing.credentials);
        // Listings that were saved without a new field must not pass for complete.
        let fields: Vec<_> = saved["credentials"][0]
            .as_object()
            .unwrap()
            .keys()
            .cloned()
            .collect();
        assert_eq!(
            (LISTING_FORMAT, fields.len()),
            (4, 34),
            "raise LISTING_FORMAT together with the saved fields: {fields:?}"
        );
    }

    #[test]
    fn shared_copy_is_restored_and_a_version_three_cache_forces_a_full_listing() {
        let scratch = cortexkit_test_support::ScratchDir::new("listing-shared-copy");
        let store = striatum_store::SqliteRouteStateStore::open(&striatum_store::dev_descriptor(
            "striatum",
            scratch.join("store.db").to_string_lossy().into_owned(),
        ))
        .unwrap();
        let live = listing_of(full_row());
        let mut old =
            super::super::apply_roster_listing(&mut Default::default(), &live, 1).unwrap();
        let mut wire: Value = serde_json::from_str(&old.roster_json).unwrap();
        wire["listing_format"] = json!(3);
        let row = wire["listing"]["credentials"][0].as_object_mut().unwrap();
        for field in ["shared_copy", "same_key", "charge_allowance"] {
            row.remove(field);
        }
        old.roster_json = wire.to_string();
        crate::account_writer::put_account_vault_roster(&store, &old).unwrap();

        let restart = || {
            let mut credentials = crate::BrocaCredentials::default();
            restore_credential_listing(&store, &mut credentials);
            credentials
        };
        let mut credentials = restart();
        assert_eq!(credentials.listed_credentials()[0].shared_copy, None);
        let mut tag = persisted_view(old);
        assert_eq!(tag, None);
        assert!(credentials.apply_listing(&live, 2));
        assert_eq!(credentials.listed_credentials()[0].shared_copy, Some(true));

        super::super::reconcile::apply_listing(
            &store,
            &SharedAccountQuota::default(),
            &live,
            2,
            &mut tag,
        )
        .unwrap();
        let saved = store.account_vault_roster().unwrap().unwrap();
        assert_eq!(persisted_view(saved).as_deref(), Some(live.view.as_str()));
        assert_eq!(restart().listed_credentials(), live.credentials.as_slice());
    }

    /// The digest covers the vault's list, not what an older version saved of it.
    #[test]
    fn a_listing_saved_without_its_charge_basis_is_replaced_by_the_same_digest() {
        let scratch = cortexkit_test_support::ScratchDir::new("listing-charge-basis");
        let store = striatum_store::SqliteRouteStateStore::open(&striatum_store::dev_descriptor(
            "striatum",
            scratch.join("store.db").to_string_lossy().into_owned(),
        ))
        .unwrap();
        let live = listing_of(full_row());
        let state = SharedAccountQuota::default();
        let basis = |credentials: &crate::BrocaCredentials| {
            credentials.listed_credentials()[0].charge_basis
        };
        let restart = || {
            let mut credentials = crate::BrocaCredentials::default();
            restore_credential_listing(&store, &mut credentials);
            credentials
        };

        // What a version before the format mark wrote for the same list.
        let mut old =
            super::super::apply_roster_listing(&mut Default::default(), &live, 1).unwrap();
        let mut wire: Value = serde_json::from_str(&old.roster_json).unwrap();
        wire.as_object_mut().unwrap().remove("listing_format");
        for field in ["charge_basis", "charge_basis_source"] {
            wire["listing"]["credentials"][0]
                .as_object_mut()
                .unwrap()
                .remove(field);
        }
        old.roster_json = wire.to_string();
        crate::account_writer::put_account_vault_roster(&store, &old).unwrap();

        let mut credentials = restart();
        assert_eq!(basis(&credentials), ChargeBasis::Unknown);
        assert!(
            credentials.apply_listing(&live, 2),
            "the first live read counts"
        );
        assert_eq!(basis(&credentials), ChargeBasis::SubscriptionIncluded);
        assert!(
            !credentials.apply_listing(&live, 3),
            "the next one is no news"
        );

        // That read is also saved, and the next restart is complete.
        let mut view = store
            .account_vault_roster()
            .unwrap()
            .and_then(persisted_view);
        assert_eq!(view, None);
        super::super::reconcile::apply_listing(&store, &state, &live, 2, &mut view).unwrap();
        let mut credentials = restart();
        assert_eq!(basis(&credentials), ChargeBasis::SubscriptionIncluded);
        assert!(!credentials.apply_listing(&live, 4));
    }

    /// The digest covers the vault's list, so it is the same whether or not the
    /// version that saved the list could decode every entry.
    #[test]
    fn an_entry_that_an_older_version_could_not_decode_is_listed_after_the_update() {
        let scratch = cortexkit_test_support::ScratchDir::new("listing-undecodable-entry");
        let store = striatum_store::SqliteRouteStateStore::open(&striatum_store::dev_descriptor(
            "striatum",
            scratch.join("store.db").to_string_lossy().into_owned(),
        ))
        .unwrap();
        let live = listing_of(full_row());
        let restart = || {
            let mut credentials = crate::BrocaCredentials::default();
            restore_credential_listing(&store, &mut credentials);
            credentials
        };

        // The older version saved the same list with an error in place of the entry.
        let without_the_entry = ScopedCredentialListing {
            view: live.view.clone(),
            undecodable_credentials: vec!["apikey:example-plan: unknown field".into()],
            ..Default::default()
        };
        let old =
            super::super::apply_roster_listing(&mut Default::default(), &without_the_entry, 1)
                .unwrap();
        crate::account_writer::put_account_vault_roster(&store, &old).unwrap();

        let mut credentials = restart();
        assert_eq!(credentials.listed_credentials().len(), 0);
        assert!(
            credentials.apply_listing(&live, 2),
            "the first live read counts"
        );
        assert_eq!(
            credentials.listed_credentials()[0].id,
            "apikey:example-plan"
        );

        // That read is also saved, so the next restart lists the entry at once.
        let mut view = store
            .account_vault_roster()
            .unwrap()
            .and_then(persisted_view);
        assert_eq!(view, None);
        super::super::reconcile::apply_listing(
            &store,
            &SharedAccountQuota::default(),
            &live,
            2,
            &mut view,
        )
        .unwrap();
        assert_eq!(restart().listed_credentials()[0].id, "apikey:example-plan");
    }

    #[test]
    fn client_upgrade_preserves_listing_wire_bytes() {
        // These are the persisted metadata fields read by routing before it serves
        // requests. A client upgrade must not silently discard or normalize them.
        let wire = json!({
            "view": "c2NvcGVkLXZpZXc=",
            "credentials": [{
                "id": "claude-login", "categories": ["llm-provider", "llm-gateway"],
                "type": "oauth", "serves": ["bearer"], "provider_ids": ["anthropic"],
                "auth_method": "subscription", "refresh_adapter": "claude",
                "state": "needs_reauth", "record_version": 42,
                "operations": ["get", "list"], "account_id": "account-1",
                "email": "person@example.test", "org_name": "Example",
                "plan_tier": "max", "plan_tier_source": "provider"
            }, {
                "id": "gateway-key", "categories": ["llm-gateway"],
                "type": "api_key", "serves": ["api_key"], "provider_ids": ["company"],
                "auth_method": null, "refresh_adapter": null,
                "state": "active", "record_version": 1, "operations": ["get"],
                "account_id": null, "email": null, "org_name": null,
                "plan_tier": null, "plan_tier_source": null
            }],
            "grant_tuples": [{"selector_kind": "category", "selector": "llm-provider", "operation": "list"},
                {"selector_kind": "category", "selector": "llm-gateway", "operation": "list"}],
            "undecodable_credentials": [], "undecodable_grants": []
        });
        let decoded = decode_list_scoped_reply(json!({"result": wire})).unwrap();
        assert!(
            decoded.undecodable_credentials.is_empty(),
            "client rejected stored credential metadata: {:?}",
            decoded.undecodable_credentials
        );
        assert!(
            decoded.undecodable_grants.is_empty(),
            "client rejected stored grants: {:?}",
            decoded.undecodable_grants
        );
        assert_eq!(
            serde_json::to_vec(&encode(&decoded)).unwrap(),
            serde_json::to_vec(&wire).unwrap(),
            "claustrum client changed routing's persisted list_scoped bytes"
        );
        let restored = decode_list_scoped_reply(json!({"result": encode(&decoded)})).unwrap();
        assert_eq!(encode(&restored), wire);
    }
}
