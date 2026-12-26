use super::*;
use crate::preferences_changed::tests::Hints;
use crate::supply_changed::{FirstReadings, Logins};
use cortexkit_claustrum_client::CredentialResolverError;

struct World {
    _scratch: ScratchDir,
    live: LiveQuota,
    hints: Hints,
    credentials: crate::SharedBrocaCredentials,
    config: PathBuf,
    persisted: tokio::sync::Mutex<Option<String>>,
    latest: Mutex<Option<ScopedCredentialListing>>,
    logins: Mutex<Logins>,
    now: i64,
}

impl World {
    async fn new() -> Self {
        let (scratch, mut live) = fixture();
        let hints = Hints::start().await;
        live.supply = Arc::new(Mutex::new(FirstReadings::new(hints.wake())));
        let logins = Mutex::new(Logins::new(hints.wake()));
        let config = scratch.join("routing.json");
        crate::test_config::write(&config, "{}").unwrap();
        Self {
            _scratch: scratch,
            live,
            hints,
            logins,
            config,
            credentials: Default::default(),
            persisted: Default::default(),
            latest: Default::default(),
            now: crate::now_ms() as i64,
        }
    }

    async fn apply(
        &self,
        reply: Result<ScopedCredentialListing, CredentialResolverError>,
    ) -> Option<String> {
        account_quota::apply_live_listing_and_refresh(
            reply,
            &self.live.accounts,
            &self.live.store,
            &self.credentials,
            &self.persisted,
            &self.latest,
            &self.config,
            &self.logins,
        )
        .await
    }

    async fn list(&self, view: &str, a: Option<(&str, &str)>) {
        let mut credentials = vec![login(CRED_B, B, "active", "pro")];
        if let Some((state, tier)) = a {
            credentials.push(login(CRED_A, A, state, tier));
        }
        self.rows(view, credentials).await;
    }

    async fn rows(&self, view: &str, credentials: Vec<ListedCredential>) {
        let listing = ScopedCredentialListing {
            view: view.into(),
            credentials,
            ..Default::default()
        };
        assert_eq!(self.apply(Ok(listing)).await.as_deref(), Some(view));
    }

    async fn initial_usage(&self, both: bool) {
        let mut entries = vec![claude(B, self.now)];
        if both {
            entries.push(claude(A, self.now));
        }
        ingest_snapshot(&self.live, self.now, &entries, true).await;
    }

    /// Whether the list that admission reads its marks from has one.
    fn marked(&self) -> bool {
        let credentials = self.credentials.lock().unwrap();
        let mut rows = credentials.listed_credentials().iter();
        rows.any(|row| row.condition.is_some())
    }

    fn admit(&self, id: &str) -> Value {
        admit(&self.live, self.now, id, id, None)
    }
}

fn login(id: &str, account: &str, state: &str, tier: &str) -> ListedCredential {
    ListedCredential {
        id: id.into(),
        account_id: Some(account.into()),
        state: state.into(),
        refresh_adapter: Some("claude".into()),
        provider_ids: vec!["anthropic".into()],
        categories: vec!["llm-provider".into()],
        credential_type: "oauth".into(),
        plan_tier: Some(tier.into()),
        ..Default::default()
    }
}

#[tokio::test(start_paused = true)]
async fn supply_new_login_wakes_after_admission_can_pick_it() {
    let mut world = World::new().await;
    world.list("one-login", None).await;
    world.hints.none().await;
    world.initial_usage(true).await;
    world.hints.none().await;
    assert_eq!(world.admit("before-new-login")["account"]["account_id"], B);

    world.list("two-logins", Some(("active", "pro"))).await;
    world.hints.next("a new login").await;
    admitted_on_a(&world.admit("after-new-login"), "cold_scored");
    world.hints.none().await;
}

#[tokio::test(start_paused = true)]
async fn supply_reactivated_login_wakes_after_admission_can_pick_it() {
    let mut world = World::new().await;
    world.initial_usage(true).await;
    world.hints.none().await;
    world
        .list("reauth-needed", Some(("needs_reauth", "pro")))
        .await;
    world.hints.none().await;
    assert_eq!(
        world.admit("before-reactivation")["account"]["account_id"],
        B
    );

    world.list("reauth-done", Some(("active", "pro"))).await;
    world.hints.next("a reactivated login").await;
    admitted_on_a(&world.admit("after-reactivation"), "cold_scored");
    world.hints.none().await;
}

#[tokio::test(start_paused = true)]
async fn supply_login_that_serves_again_wakes_after_its_mark_is_gone() {
    let mut world = World::new().await;
    world.initial_usage(true).await;
    world.hints.none().await;
    let mut marked = login(CRED_A, A, "active", "pro");
    marked.condition = Some(cortexkit_claustrum_client::ListedCredentialCondition {
        reason: "provider_ineligible".into(),
        since_ms: world.now as u64,
    });
    world
        .rows("marked", vec![login(CRED_B, B, "active", "pro"), marked])
        .await;
    world.hints.none().await;
    assert!(world.marked());

    world.list("mark-gone", Some(("active", "pro"))).await;
    world.hints.next("a login that serves again").await;
    assert!(!world.marked());
    world.hints.none().await;
}

#[tokio::test(start_paused = true)]
async fn supply_replaced_key_wakes_and_a_renewed_sign_in_does_not() {
    let mut world = World::new().await;
    let rows = |key_version, login_version| {
        let mut key = login("apikey:anthropic:example", "", "active", "");
        key.account_id = None;
        key.plan_tier = None;
        key.refresh_adapter = None;
        key.credential_type = "apikey".into();
        key.auth_method = Some("apikey".into());
        key.record_version = key_version;
        let mut signed_in = login(CRED_B, B, "active", "pro");
        signed_in.record_version = login_version;
        vec![signed_in, key]
    };
    world.rows("first", rows(1, 1)).await;
    world.hints.none().await;
    world.rows("sign-in renewed", rows(1, 2)).await;
    world.hints.none().await;
    world.rows("key replaced", rows(2, 2)).await;
    world.hints.next("a replaced key").await;
    world.hints.none().await;
}

#[tokio::test(start_paused = true)]
async fn supply_plan_change_wakes_after_the_new_tier_is_visible() {
    let mut world = World::new().await;
    world.list("before-upgrade", Some(("active", "pro"))).await;
    world.initial_usage(true).await;
    world.hints.none().await;

    world.list("after-upgrade", Some(("active", "max"))).await;
    world.hints.next("a changed plan tier").await;
    let tier = world
        .credentials
        .lock()
        .unwrap()
        .listed_credentials()
        .iter()
        .find(|row| row.id == CRED_A)
        .unwrap()
        .plan_tier
        .clone();
    assert_eq!(tier.as_deref(), Some("max"));
    admitted_on_a(&world.admit("after-upgrade"), "cold_scored");
    world.hints.none().await;
}

#[tokio::test(start_paused = true)]
async fn supply_first_usable_reading_wakes_after_admission_can_pick_it() {
    let mut world = World::new().await;
    world.initial_usage(false).await;
    world.hints.none().await;
    world.list("before-reading", Some(("active", "pro"))).await;
    world.hints.none().await;
    assert_eq!(world.admit("before-reading")["account"]["account_id"], B);

    world.live.store_sample(timed_out_claude()).unwrap();
    world.hints.none().await;
    world.live.store_sample(claude(A, world.now)).unwrap();
    world.hints.next("a first usable reading").await;
    admitted_on_a(&world.admit("after-reading"), "cold_scored");
    world.hints.none().await;

    world
        .live
        .store_sample(claude(A, world.now + 1_000))
        .unwrap();
    world.hints.none().await;
    let mut reset = claude(A, world.now + 2_000);
    reset["usage"]["primary"]["usedPercent"] = json!(0);
    reset["usage"]["primary"]["resetsAt"] = json!(rfc3339(world.now + 300_000));
    world.live.store_sample(reset).unwrap();
    world.hints.none().await;
}

fn primary(account: &str, at: i64, percent: f64, end: i64) -> Value {
    let mut entry = claude(account, at);
    entry["usage"]["primary"]["usedPercent"] = json!(percent);
    entry["usage"]["primary"]["rawUsedPercent"] = json!(percent);
    entry["usage"]["primary"]["resetsAt"] = json!(rfc3339(end));
    entry
}

#[tokio::test(start_paused = true)]
async fn supply_quota_reset_saved_reset_wakes_without_moving_the_end() {
    let mut world = World::new().await;
    world.list("two-logins", Some(("active", "pro"))).await;
    let end = world.now + 300_000;
    let mut full = primary(A, world.now, 100.0, end);
    full["savedResets"] = json!({"availableCount": 1});
    ingest_snapshot(&world.live, world.now, &[full, claude(B, world.now)], true).await;
    world.hints.none().await;
    assert_eq!(
        world.admit("before-saved-reset")["account"]["account_id"],
        B
    );

    let at = world.now + 1_000;
    let mut reset = primary(A, at, 0.0, end);
    reset["savedResets"] = json!({"availableCount": 0});
    ingest_snapshot(&world.live, at, &[reset, claude(B, at)], true).await;
    world.hints.next("a saved reset at the same end date").await;
    admitted_on_a(
        &admit(
            &world.live,
            at,
            "after-saved-reset",
            "after-saved-reset",
            None,
        ),
        "cold_scored",
    );
    world.hints.none().await;
}

#[tokio::test(start_paused = true)]
async fn supply_quota_reset_rollover_wakes_on_the_new_incremental_reading() {
    let mut world = World::new().await;
    world.list("two-logins", Some(("active", "pro"))).await;
    let bus = bus();
    let mut cursor = Cursor::new(&bus, &world.live).await;
    let end = world.now + 1_000;
    let mut full = primary(A, world.now, 100.0, end);
    full["epoch"] = json!("rollover");
    full["seq"] = json!(1);
    let mut source = Source {
        snapshot: json!({"result": [full, claude(B, world.now)], "completeProviders": ["claude"]})
            .to_string()
            .into_bytes(),
        ..Default::default()
    };
    let mut sequence = SequenceState::default();
    {
        let _clock = crate::InjectedClock::set(world.now as u64);
        publish(&bus, &mut source, &full.to_string()).await;
        consume_one(
            &mut cursor,
            &mut source,
            &world.live,
            &mut sequence,
            SUBJECT,
        )
        .await
        .unwrap();
    }
    world.hints.none().await;

    let at = end + 1_000;
    {
        let _clock = crate::InjectedClock::set(at as u64);
        tokio::time::advance(Duration::from_secs(2)).await;
        world.hints.none().await;
        let mut reset = primary(A, at, 3.0, end + 300 * 60_000);
        reset["epoch"] = json!("rollover");
        reset["seq"] = json!(2);
        publish(&bus, &mut source, &reset.to_string()).await;
        consume_one(
            &mut cursor,
            &mut source,
            &world.live,
            &mut sequence,
            SUBJECT,
        )
        .await
        .unwrap();
    }
    assert_eq!((cursor.acks, source.snapshots), (2, 1));
    world.hints.next("a new reading after rollover").await;
    world.hints.none().await;
}

#[tokio::test(start_paused = true)]
async fn supply_quota_reset_multiple_limits_share_one_hint_and_replays_are_silent() {
    let mut world = World::new().await;
    world.list("two-logins", Some(("active", "pro"))).await;
    let end = world.now + 300_000;
    let full = [
        primary(A, world.now, 100.0, end),
        primary(B, world.now, 100.0, end),
    ];
    ingest_snapshot(&world.live, world.now, &full, true).await;
    world.hints.none().await;

    let at = world.now + 1_000;
    let reset = [primary(A, at, 4.0, end), primary(B, at, 3.0, end)];
    let committed = {
        let _clock = crate::InjectedClock::set(at as u64);
        let body = json!({"result": reset, "completeProviders": ["claude"]});
        world
            .live
            .commit_body(body.to_string().as_bytes(), false)
            .unwrap()
    };
    world.hints.none().await;
    world.live.publish(committed).unwrap();
    world
        .hints
        .next("two limits reopening in the same publication")
        .await;
    world.hints.none().await;
    ingest_snapshot(&world.live, at + 1_000, &reset, true).await;
    world.hints.none().await;
}

#[tokio::test(start_paused = true)]
async fn supply_quota_reset_unconfirmed_or_mismatched_readings_do_not_wake() {
    let mut world = World::new().await;
    world.list("two-logins", Some(("active", "pro"))).await;
    let end = world.now + 3_600_000;
    let at = world.now + 1_000;
    let full = primary(A, world.now, 100.0, end);
    let open = primary(A, at, 5.0, end);
    let other = primary(B, world.now, 50.0, end);
    let alter = |key: &str, value: Value| {
        let mut reading = open.clone();
        reading[key] = value;
        reading
    };
    let mut only_effective = open.clone();
    only_effective["usage"]["primary"]["rawUsedPercent"] = json!(100.0);
    let mut wrong_period = open.clone();
    wrong_period["usage"]["primary"]["windowMinutes"] = json!(60);
    let mut another_window = open.clone();
    another_window["usage"]["primary"] = Value::Null;
    let mut still_full = full.clone();
    still_full["fetchedAt"] = json!(rfc3339(end + 1_000));

    for (incoming, receipt) in [
        (only_effective, at),
        (wrong_period, at),
        (another_window, at),
        (alter("credentialRef", json!(CRED_B)), at),
        (alter("provider", json!("other-adapter")), at),
        (alter("fetchedAt", json!(rfc3339(world.now))), at),
        (alter("fetchedAt", json!(rfc3339(world.now - 1_000))), at),
        (open.clone(), at + 21 * 60_000),
        (alter("stale", json!({"class": "upstream_failed"})), at),
        (alter("error", json!("upstream rejected the read")), at),
        (still_full, end + 1_000),
    ] {
        ingest_snapshot(&world.live, world.now, &[full.clone(), other.clone()], true).await;
        world.hints.none().await;
        ingest_snapshot(&world.live, receipt, &[incoming, other.clone()], true).await;
        world.hints.none().await;
    }

    ingest_snapshot(&world.live, world.now, &[full, other.clone()], true).await;
    ingest_snapshot(&world.live, at, &[other.clone()], true).await;
    world.hints.none().await;
    ingest_snapshot(&world.live, at + 1_000, &[open, other], true).await;
    world.hints.none().await;
}

#[tokio::test(start_paused = true)]
async fn supply_quota_reset_scoped_windows_match_by_id_not_position() {
    let mut world = World::new().await;
    world.list("two-logins", Some(("active", "pro"))).await;
    let end = world.now + 300_000;
    let scoped = |id, percent| {
        json!({"id": id, "window": {"usedPercent": percent, "windowMinutes": 300,
                                    "resetsAt": rfc3339(end)}})
    };
    let row = |at, scoped_windows: Vec<Value>| {
        let mut entry = claude(A, at);
        entry["usage"]["extraRateWindows"] = json!(scoped_windows);
        entry
    };
    let full = row(world.now, vec![scoped("opus", 100), scoped("sonnet", 40)]);
    ingest_snapshot(&world.live, world.now, &[full], true).await;
    world.hints.none().await;

    let at = world.now + 1_000;
    let other = row(
        at,
        vec![
            scoped("sonnet", 20),
            scoped("haiku", 5),
            scoped("opus", 100),
        ],
    );
    ingest_snapshot(&world.live, at, &[other], true).await;
    world.hints.none().await;

    let at = at + 1_000;
    let reopened = row(at, vec![scoped("opus", 5), scoped("sonnet", 20)]);
    ingest_snapshot(&world.live, at, &[reopened], true).await;
    world.hints.next("the same scoped window with room").await;
    world.hints.none().await;
}

#[tokio::test(start_paused = true)]
async fn supply_quota_reset_releasing_an_admission_is_silent() {
    use crate::account_selection::ACCOUNT_RELEASE_OP;

    let mut world = World::new().await;
    world.list("two-logins", Some(("active", "pro"))).await;
    world.initial_usage(true).await;
    world.hints.none().await;
    admitted_on_a(&world.admit("released-admission"), "cold_scored");
    let body = json!({"method": ACCOUNT_RELEASE_OP, "params": {
        "admission_id": "released-admission"
    }});
    let ctx = Ctx {
        store: &world.live.store,
        accounts: Some(&world.live.accounts),
        flags: AccountSelectionFlags { enabled: true },
        policy: &AllocatorPolicy::default(),
        now_ms: world.now + 1_000,
        classes: None,
    };
    let released = handle(
        ACCOUNT_RELEASE_OP,
        body.to_string().as_bytes(),
        "reserved:broca",
        &ctx,
    );
    assert!(matches!(released, OpReply::Result(value) if value["release"]["released"] == true));
    world.hints.none().await;
}

#[tokio::test(start_paused = true)]
async fn supply_equal_removed_and_failed_listings_are_silent() {
    let mut world = World::new().await;
    world.list("two-logins", Some(("active", "pro"))).await;
    world.initial_usage(true).await;
    world.hints.none().await;
    world.list("two-logins", Some(("active", "pro"))).await;
    world.initial_usage(true).await;
    world.hints.none().await;
    world
        .list("new-digest-same-logins", Some(("active", "pro")))
        .await;
    world.hints.none().await;
    assert!(world
        .apply(Err(CredentialResolverError::transport("vault unavailable")))
        .await
        .is_none());
    world.hints.none().await;
    world
        .list("new-digest-same-logins", Some(("active", "pro")))
        .await;
    world.hints.none().await;
    world.list("one-login", None).await;
    world.hints.none().await;
    assert_eq!(world.admit("removed-login")["account"]["account_id"], B);
}

#[tokio::test(start_paused = true)]
async fn supply_login_and_quota_publications_share_the_debounce() {
    let mut world = World::new().await;
    world.list("one-login", None).await;
    world.initial_usage(false).await;
    world.hints.none().await;

    world.list("two-logins", Some(("active", "pro"))).await;
    tokio::time::advance(Duration::from_millis(75)).await;
    world.live.store_sample(claude(A, world.now)).unwrap();
    world
        .hints
        .next("closely spaced login and quota changes")
        .await;
    admitted_on_a(&world.admit("after-burst"), "cold_scored");
    world.hints.none().await;
}
