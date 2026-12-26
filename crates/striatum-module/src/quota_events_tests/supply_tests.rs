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
