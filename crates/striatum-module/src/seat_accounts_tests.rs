use super::*;

const WORKSPACE: &str = "workspace-1";

fn row(id: &str, adapter: &str, account: &str) -> ListedCredential {
    ListedCredential {
        id: id.into(),
        refresh_adapter: Some(adapter.into()),
        account_id: Some(account.into()),
        state: "active".into(),
        ..Default::default()
    }
}

fn listing(rows: Vec<ListedCredential>) -> ScopedCredentialListing {
    ScopedCredentialListing {
        credentials: rows,
        view: "view".into(),
        ..Default::default()
    }
}

fn derive_persons(
    listing: &ScopedCredentialListing,
    persons: &[(&str, &str)],
) -> (ScopedCredentialListing, SeatAccounts) {
    let persons: BTreeMap<String, String> = persons
        .iter()
        .map(|(credential, person)| ((*credential).to_owned(), (*person).to_owned()))
        .collect();
    derive_with(listing, |row| persons.get(&row.id).cloned())
}

fn accounts(listing: &ScopedCredentialListing) -> Vec<Option<&str>> {
    listing
        .credentials
        .iter()
        .map(|row| row.account_id.as_deref())
        .collect()
}

#[test]
fn seat_keys_split_a_workspace_whose_every_sign_in_names_a_distinct_person() {
    let raw = listing(vec![
        row("seat-a", "adapter", WORKSPACE),
        row("seat-b", "adapter", WORKSPACE),
    ]);
    let (derived, seats) = derive_persons(&raw, &[("seat-a", "pa"), ("seat-b", "pb")]);
    assert_eq!(
        accounts(&derived),
        [Some("workspace-1:pa"), Some("workspace-1:pb")]
    );
    assert_eq!(seats.vault_account("workspace-1:pa"), WORKSPACE);
    assert_eq!(seats.vault_account("other"), "other");
    assert_eq!(
        seats.incoming(WORKSPACE, None),
        ["workspace-1:pa", "workspace-1:pb"]
    );
    assert_eq!(
        seats.incoming(WORKSPACE, Some("seat-b")),
        ["workspace-1:pb"]
    );
    assert_eq!(
        seats.incoming_one(WORKSPACE, Some("seat-a")),
        "workspace-1:pa"
    );
    assert_eq!(seats.incoming_one(WORKSPACE, None), WORKSPACE);
    assert!(seats.names(WORKSPACE, Some("seat-a"), "workspace-1:pa"));
    assert!(!seats.names(WORKSPACE, Some("seat-a"), "workspace-1:pb"));
    assert!(seats.names(WORKSPACE, None, "workspace-1:pb"));
}

#[test]
fn seat_keys_keep_a_workspace_with_any_unknown_person_merged() {
    let raw = listing(vec![
        row("seat-a", "adapter", WORKSPACE),
        row("seat-b", "adapter", WORKSPACE),
    ]);
    let (derived, seats) = derive_persons(&raw, &[("seat-a", "pa")]);
    assert_eq!(derived, raw);
    assert!(seats.is_empty());
    assert_eq!(seats.incoming(WORKSPACE, Some("seat-a")), [WORKSPACE]);
}

#[test]
fn seat_keys_never_change_a_single_person_or_a_single_sign_in() {
    let raw = listing(vec![
        row("seat-a", "adapter", WORKSPACE),
        row("seat-a2", "adapter", WORKSPACE),
        row("solo", "adapter", "solo-workspace"),
        // A combined person:organization id is already one person's account.
        row("combined", "other", "person-1:org-1"),
    ]);
    let (derived, seats) = derive_persons(
        &raw,
        &[
            ("seat-a", "pa"),
            ("seat-a2", "pa"),
            ("solo", "ps"),
            ("combined", "person-1"),
        ],
    );
    assert_eq!(derived, raw);
    assert!(seats.is_empty());
}

#[test]
fn seat_keys_group_by_refresh_adapter_as_well_as_account() {
    let raw = listing(vec![
        row("seat-a", "adapter", WORKSPACE),
        row("seat-b", "another", WORKSPACE),
    ]);
    let (derived, _) = derive_persons(&raw, &[("seat-a", "pa"), ("seat-b", "pb")]);
    assert_eq!(derived, raw);
}

#[test]
fn seat_readings_map_by_sign_in_then_by_person() {
    let raw = listing(vec![
        row("seat-a", "adapter", WORKSPACE),
        row("seat-b", "adapter", WORKSPACE),
        row("solo", "adapter", "solo-workspace"),
    ]);
    let (_, seats) = derive_persons(&raw, &[("seat-a", "pa"), ("seat-b", "pb"), ("solo", "ps")]);
    let rekey = |key: &str| ReadingAccount::Rekey(key.to_owned());
    // The sign-in decides, with or without a person.
    assert_eq!(
        seats.reading_account(Some(WORKSPACE), Some("seat-a"), None),
        rekey("workspace-1:pa")
    );
    assert_eq!(
        seats.reading_account(Some(WORKSPACE), Some("seat-b"), Some("pb")),
        rekey("workspace-1:pb")
    );
    // Already mapped: nothing to do.
    assert_eq!(
        seats.reading_account(Some("workspace-1:pa"), Some("seat-a"), Some("pa")),
        ReadingAccount::Keep
    );
    // A person the vault does not list for the sign-in is another allowance.
    assert_eq!(
        seats.reading_account(Some(WORKSPACE), Some("seat-a"), Some("pb")),
        ReadingAccount::Conflict
    );
    assert_eq!(
        seats.reading_account(Some("solo-workspace"), Some("solo"), Some("px")),
        ReadingAccount::Conflict
    );
    // Without a listed sign-in, the person chooses the seat.
    assert_eq!(
        seats.reading_account(Some(WORKSPACE), Some("gone"), Some("pb")),
        rekey("workspace-1:pb")
    );
    // A person who is no listed seat of the workspace names no account.
    assert_eq!(
        seats.reading_account(Some(WORKSPACE), Some("gone"), Some("px")),
        ReadingAccount::NoSeat {
            workspace: WORKSPACE.into()
        }
    );
    assert_eq!(
        seats.reading_account(Some(WORKSPACE), None, None),
        ReadingAccount::NoSeat {
            workspace: WORKSPACE.into()
        }
    );
    // Unsplit accounts are untouched.
    assert_eq!(
        seats.reading_account(Some("solo-workspace"), Some("solo"), Some("ps")),
        ReadingAccount::Keep
    );
    assert_eq!(
        seats.reading_account(Some("unknown"), None, None),
        ReadingAccount::Keep
    );
}

#[test]
fn seat_no_seat_warning_is_claimed_once_per_workspace_per_hour() {
    let workspace = "no-seat-warning-test-workspace";
    assert!(claim_no_seat_warning(workspace, 1_000));
    assert!(!claim_no_seat_warning(workspace, 1_000 + 59 * 60_000));
    assert!(claim_no_seat_warning("no-seat-warning-other", 1_000));
    assert!(claim_no_seat_warning(workspace, 1_000 + 60 * 60_000));
}

#[test]
fn seat_keys_leave_a_combined_person_organization_row_unchanged() {
    // The vault's recorded Claude row: `person_id` present, and its
    // `account_id` already one person's `<person>:<organization>` account.
    let wire: serde_json::Value = serde_json::from_str(include_str!(
        "../fixtures/claustrum-list-scoped-claude-org-identity-v1.json"
    ))
    .unwrap();
    let raw = cortexkit_claustrum_client::decode_list_scoped_reply(wire.clone()).unwrap();
    let row = &wire["result"]["credentials"][0];
    let person = row["person_id"].as_str().unwrap().to_owned();
    assert!(raw.credentials[0]
        .account_id
        .as_deref()
        .unwrap()
        .starts_with(&format!("{person}:")));
    let (derived, seats) = derive_with(&raw, |_| Some(person.clone()));
    assert_eq!(derived, raw);
    assert!(seats.is_empty());
    assert_eq!(seats.person(&raw.credentials[0].id), Some(person.as_str()));
}

#[test]
fn seat_keys_never_reach_the_wire() {
    let raw = listing(vec![
        row("seat-a", "adapter", WORKSPACE),
        row("seat-b", "adapter", WORKSPACE),
        row("solo", "adapter", "solo-workspace"),
    ]);
    let (_, seats) = derive_persons(&raw, &[("seat-a", "pa"), ("seat-b", "pb")]);
    let mut answer = serde_json::json!({
        "account": {"account_id": "workspace-1:pa", "credential_id": "seat-a"},
        "offer": {"account": "workspace-1:pb"},
        "observation": {"served_account_id": "workspace-1:pa"},
        "unrelated": "workspace-1:pa",
    });
    seats.to_wire(&mut answer);
    assert_eq!(answer["account"]["account_id"], WORKSPACE);
    assert_eq!(answer["offer"]["account"], WORKSPACE);
    assert_eq!(answer["observation"]["served_account_id"], WORKSPACE);
    // Only account members are mapped.
    assert_eq!(answer["unrelated"], "workspace-1:pa");

    // Every seat excluded: the workspace is listed once.
    let mut all = serde_json::json!({"exclusions": [
        {"account_id": "workspace-1:pa", "reason": "confirmed_fence"},
        {"account_id": "workspace-1:pb", "reason": "confirmed_fence"},
        {"account_id": "solo-workspace", "reason": "quota_missing"},
    ]});
    seats.to_wire(&mut all);
    assert_eq!(
        all["exclusions"],
        serde_json::json!([
            {"account_id": WORKSPACE, "reason": "confirmed_fence"},
            {"account_id": "solo-workspace", "reason": "quota_missing"},
        ])
    );
    // One seat still open: the workspace is not limited as a whole.
    let mut partial = serde_json::json!({"exclusions": [
        {"account_id": "workspace-1:pa", "reason": "confirmed_fence"},
    ]});
    seats.to_wire(&mut partial);
    assert_eq!(partial["exclusions"], serde_json::json!([]));
}

#[test]
fn seat_exclusions_report_the_seat_that_recovers_first() {
    let raw = listing(vec![
        row("seat-a", "adapter", WORKSPACE),
        row("seat-b", "adapter", WORKSPACE),
    ]);
    let (_, seats) = derive_persons(&raw, &[("seat-a", "pa"), ("seat-b", "pb")]);
    let later = serde_json::json!(
        {"account_id": "workspace-1:pa", "reason": "confirmed_fence", "reset_at_ms": 9_000}
    );
    let earlier = serde_json::json!(
        {"account_id": "workspace-1:pb", "reason": "below_reserve", "reset_at_ms": 5_000}
    );
    // A seat's own latest exclusion binds it: seat A is usable at 9 000 only.
    let seat_a_undated =
        serde_json::json!({"account_id": "workspace-1:pa", "reason": "quota_missing"});
    for order in [
        vec![later.clone(), earlier.clone()],
        vec![earlier.clone(), later.clone()],
        vec![seat_a_undated.clone(), earlier.clone(), later.clone()],
        vec![later.clone(), earlier.clone(), seat_a_undated.clone()],
    ] {
        let mut detail = serde_json::json!({ "exclusions": order });
        seats.to_wire(&mut detail);
        assert_eq!(
            detail["exclusions"],
            serde_json::json!([
                {"account_id": WORKSPACE, "reason": "below_reserve", "reset_at_ms": 5_000}
            ]),
            "{detail}"
        );
    }
    // Seat B's latest exclusion is later than seat A's: seat A recovers first.
    let mut detail = serde_json::json!({"exclusions": [
        later.clone(),
        earlier.clone(),
        {"account_id": "workspace-1:pb", "reason": "confirmed_fence", "reset_at_ms": 12_000},
    ]});
    seats.to_wire(&mut detail);
    assert_eq!(
        detail["exclusions"],
        serde_json::json!([
            {"account_id": WORKSPACE, "reason": "confirmed_fence", "reset_at_ms": 9_000}
        ])
    );
}
