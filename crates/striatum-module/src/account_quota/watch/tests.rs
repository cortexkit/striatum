use super::*;
use crate::account_quota::{apply_live_listing, AccountQuotaState};
use cortexkit_claustrum_client::decode_list_scoped_reply;
use serde_json::json;
use std::sync::Mutex;
use tokio::sync::{mpsc, oneshot};

fn notice(epoch: &str, seq: u64, view: &str) -> WatchNotice {
    WatchNotice::decode(
        &serde_json::to_vec(&json!({
            "kind": "changed", "epoch": epoch, "seq": seq, "view": view, "keys": "a2V5cw=="
        }))
        .unwrap(),
    )
    .unwrap()
}

fn listing(view: &str, state: &str) -> ScopedCredentialListing {
    decode_list_scoped_reply(json!({"result": {
        "view": view,
        "credentials": [{"id": "oauth:anthropic:login", "categories": ["llm-provider"],
            "type": "oauth", "serves": ["anthropic"], "provider_ids": ["anthropic"],
            "auth_method": "claude-code", "refresh_adapter": "claude",
            "state": state, "record_version": 1, "operations": ["get"], "account_id": "a"}],
        "grant_tuples": []
    }}))
    .unwrap()
}

#[test]
fn unchanged_digest_does_not_schedule_a_read() {
    let mut inventory = Inventory::default();
    inventory.tracker.opened();
    inventory.notice(&notice("epoch-a", 1, "view-a"));
    assert!(inventory.take_pending());
    inventory.applied("view-a", true);
    inventory.notice(&notice("epoch-a", 2, "view-a"));
    assert!(!inventory.take_pending());
    assert!(inventory.confirmed);
}

#[test]
fn a_read_ahead_of_the_coalesced_notice_becomes_confirmed_without_another_read() {
    let mut inventory = Inventory::default();
    inventory.tracker.opened();
    inventory.notice(&notice("epoch-a", 1, "view-a"));
    assert!(inventory.take_pending());
    inventory.applied("view-b", true);
    assert!(!inventory.confirmed);
    inventory.notice(&notice("epoch-a", 2, "view-b"));
    assert!(!inventory.take_pending());
    assert!(inventory.confirmed);
}

#[test]
fn epoch_change_rereads_even_an_unchanged_digest() {
    let mut inventory = Inventory::default();
    inventory.tracker.opened();
    inventory.notice(&notice("epoch-a", 1, "view-a"));
    assert!(inventory.take_pending());
    inventory.applied("view-a", true);
    inventory.notice(&notice("epoch-b", 1, "view-a"));
    assert!(inventory.take_pending());
    assert!(!inventory.confirmed);
}

#[test]
fn burst_coalesces_to_one_read_plus_one_during_that_read() {
    let mut inventory = Inventory::default();
    inventory.tracker.opened();
    for seq in 1..=20 {
        inventory.notice(&notice("epoch-a", seq, &format!("view-{seq}")));
    }
    assert!(inventory.take_pending());
    assert!(!inventory.take_pending(), "only one read may be started");
    // The first read is held open while more notices arrive.
    for seq in 21..=40 {
        inventory.notice(&notice("epoch-a", seq, &format!("view-{seq}")));
    }
    inventory.applied("view-20", true);
    assert!(
        !inventory.confirmed,
        "an older read cannot acknowledge newer notices"
    );
    assert!(inventory.take_pending());
    assert!(
        !inventory.take_pending(),
        "the burst adds only one follow-up"
    );
    inventory.applied("view-40", true);
    assert!(inventory.confirmed);
    inventory.notice(&notice("epoch-a", 41, "view-40"));
    assert!(!inventory.take_pending());
}

#[test]
fn unknown_method_falls_back_and_live_cadence_switches() {
    let mut inventory = Inventory::default();
    inventory.tracker.opened();
    assert_eq!(cadence(false), Duration::from_secs(60));
    inventory.notice(&notice("epoch-a", 1, "view-a"));
    inventory.take_pending();
    inventory.applied("view-a", true);
    assert_eq!(cadence(true), Duration::from_secs(900));
    assert_eq!(
        inventory.closed(ScopedWatchOutcome::Unsupported),
        WatchAction::Fallback
    );
    assert!(!inventory.confirmed);
    assert_eq!(cadence(false), Duration::from_secs(60));
    assert!(inventory.take_pending());
}

#[test]
fn pending_digest_and_dropped_old_watch_clear_confirmation_and_read_immediately() {
    let mut inventory = Inventory::default();
    inventory.tracker.opened();
    inventory.notice(&notice("epoch-a", 1, "view-a"));
    inventory.take_pending();
    inventory.applied("view-a", true);
    let mut credentials = crate::BrocaCredentials::default();
    credentials.apply_listing(&listing("view-a", "active"), 1);
    credentials.set_watch_confirmed(
        inventory
            .latest_view
            .as_deref()
            .filter(|_| inventory.confirmed),
    );
    assert!(credentials.listing_is_fresh(900_002));
    inventory.notice(&notice("epoch-a", 2, "view-b"));
    credentials.set_watch_confirmed(
        inventory
            .latest_view
            .as_deref()
            .filter(|_| inventory.confirmed),
    );
    assert!(!credentials.listing_is_fresh(900_002));
    assert!(inventory.take_pending());
    inventory.applied("view-b", true);
    credentials.apply_listing(&listing("view-b", "active"), 1);
    credentials.set_watch_confirmed(
        inventory
            .latest_view
            .as_deref()
            .filter(|_| inventory.confirmed),
    );
    assert!(credentials.listing_is_fresh(900_002));
    assert_eq!(
        inventory.closed(ScopedWatchOutcome::Ended),
        WatchAction::ResubscribeAndReread
    );
    credentials.set_watch_confirmed(
        inventory
            .latest_view
            .as_deref()
            .filter(|_| inventory.confirmed),
    );
    assert!(!credentials.listing_is_fresh(900_002));
    assert!(
        inventory.take_pending(),
        "loss is due now, without a poll tick"
    );
}

type Reply = oneshot::Sender<ScopedCredentialListing>;
struct FakeRoute {
    stream: Mutex<Option<mpsc::UnboundedReceiver<Result<WatchNotice, ScopedWatchOutcome>>>>,
    reads: mpsc::UnboundedSender<Reply>,
}
struct FakeStream(mpsc::UnboundedReceiver<Result<WatchNotice, ScopedWatchOutcome>>);

#[async_trait::async_trait]
impl NoticeStream for FakeStream {
    async fn event(&mut self) -> Result<WatchNotice, ScopedWatchOutcome> {
        self.0
            .recv()
            .await
            .unwrap_or(Err(ScopedWatchOutcome::Ended))
    }
}

#[async_trait::async_trait]
impl Route for FakeRoute {
    async fn open(&self) -> Result<Box<dyn NoticeStream>, CredentialResolverError> {
        Ok(Box::new(FakeStream(
            self.stream.lock().unwrap().take().unwrap(),
        )))
    }
    async fn list(&self) -> Result<ScopedCredentialListing, CredentialResolverError> {
        let (reply, receive) = oneshot::channel();
        self.reads.send(reply).unwrap();
        Ok(receive.await.unwrap())
    }
}

#[tokio::test(start_paused = true)]
async fn a_request_has_the_list_read_without_waiting_for_the_next_poll() {
    let credentials = Arc::new(Mutex::new(crate::BrocaCredentials::default()));
    let wake = credentials.lock().unwrap().vault_list_wake.clone();
    let (_events, stream) = mpsc::unbounded_channel();
    let (reads, mut requests) = mpsc::unbounded_channel();
    let route = Arc::new(FakeRoute {
        stream: Mutex::new(Some(stream)),
        reads,
    });
    let state = Arc::new(Mutex::new(AccountQuotaState::default()));
    let started = Instant::now();
    let task = tokio::spawn(run(
        route,
        state,
        Arc::clone(&credentials),
        |reply: Result<ScopedCredentialListing, CredentialResolverError>| async move {
            reply.ok().map(|listing| listing.view)
        },
    ));
    let first = requests.recv().await.unwrap();
    wake.notify_one();
    tokio::task::yield_now().await;
    first.send(listing("view-a", "active")).unwrap();
    tokio::task::yield_now().await;
    assert!(
        requests.try_recv().is_err(),
        "a read under way answers the request as well"
    );
    wake.notify_one();
    let second = requests.recv().await.unwrap();
    second.send(listing("view-a", "active")).unwrap();
    assert_eq!(Instant::now(), started, "a timer caused the read");
    task.abort();
    assert!(task.await.unwrap_err().is_cancelled());
}

#[tokio::test]
async fn needs_reauth_notice_reloads_and_removes_login_without_polling() {
    let scratch = cortexkit_test_support::ScratchDir::new("vault-watch-listing");
    let store = Arc::new(
        striatum_store::SqliteRouteStateStore::open(&striatum_store::dev_descriptor(
            "striatum",
            scratch.path().join("store.db").to_string_lossy(),
        ))
        .unwrap(),
    );
    let state = Arc::new(Mutex::new(AccountQuotaState::default()));
    let credentials = Arc::new(Mutex::new(crate::BrocaCredentials::default()));
    // Seed the saved startup view; the watch must invalidate this active login.
    credentials
        .lock()
        .unwrap()
        .apply_listing(&listing("view-a", "active"), crate::now_ms());
    let fact = crate::tests::fact("anthropic", "sonnet");
    assert_eq!(
        credentials.lock().unwrap().serving_identities(&fact).len(),
        1
    );
    let (events, stream) = mpsc::unbounded_channel();
    let (reads, mut requests) = mpsc::unbounded_channel();
    let route = Arc::new(FakeRoute {
        stream: Mutex::new(Some(stream)),
        reads,
    });
    let persisted = Arc::new(tokio::sync::Mutex::new(None));
    let latest = Arc::new(Mutex::new(None));
    let (roster_published, roster_ready) = oneshot::channel();
    let (resume, wait_for_reader) = oneshot::channel();
    let pause = Arc::new(Mutex::new(Some((roster_published, wait_for_reader))));
    let task = tokio::spawn(run(route, Arc::clone(&state), Arc::clone(&credentials), {
        let (state, credentials) = (Arc::clone(&state), Arc::clone(&credentials));
        move |reply| {
            let (state, credentials, store, persisted, latest) = (
                Arc::clone(&state),
                Arc::clone(&credentials),
                Arc::clone(&store),
                Arc::clone(&persisted),
                Arc::clone(&latest),
            );
            let pause = Arc::clone(&pause);
            let reauth = reply.as_ref().is_ok_and(|listing| listing.view == "view-b");
            async move {
                apply_live_listing(
                    reply,
                    &state,
                    &store,
                    &credentials,
                    &persisted,
                    &latest,
                    move || {
                        if reauth {
                            let (published, wait) = pause.lock().unwrap().take().unwrap();
                            published.send(()).unwrap();
                            let _ = wait.blocking_recv();
                        }
                    },
                )
                .await
            }
        }
    }));
    // No timer advances: every list request is explicitly released by the fake vault.
    let first = requests.recv().await.unwrap();
    events.send(Ok(notice("epoch-a", 1, "view-a"))).unwrap();
    while state.lock().unwrap().vault_watch.last_seq != Some(1) {
        tokio::task::yield_now().await;
    }
    first.send(listing("view-a", "active")).unwrap();
    requests
        .recv()
        .await
        .unwrap()
        .send(listing("view-a", "active"))
        .unwrap();
    while !credentials.lock().unwrap().listing_is_fresh(u64::MAX) {
        tokio::task::yield_now().await;
    }
    events.send(Ok(notice("epoch-a", 2, "view-b"))).unwrap();
    requests
        .recv()
        .await
        .unwrap()
        .send(listing("view-b", "needs_reauth"))
        .unwrap();
    // Sample credentials once the quota roster is published: they must
    // already leave out the login the new roster removed.
    roster_ready.await.unwrap();
    assert!(
        credentials
            .lock()
            .unwrap()
            .serving_identities(&fact)
            .is_empty(),
        "the login must stop being a routing candidate when the watched listing marks needs_reauth"
    );
    assert_eq!(state.lock().unwrap().vault_watch.last_seq, Some(2));
    resume.send(()).unwrap();
    task.abort();
    assert!(task.await.unwrap_err().is_cancelled());
}

const STARTUP_NOW: u64 = 1_800_000_000_000;
const RUNNER: &str = "example-runner";
const FIRST: &str = "example-first";
const SECOND: &str = "example-second";
const MODEL: &str = "example-model";
const GATEWAY_VIEW: &str = "gateway-only";
const PLATFORM_VIEW: &str = "gateway-and-platform";

fn startup_listing(has_platform_key: bool) -> ScopedCredentialListing {
    let credential = |id, provider, method| {
        json!({"id": id, "categories": ["llm-provider"], "type": "apikey",
            "serves": [provider], "provider_ids": [provider], "auth_method": method,
            "state": "active", "record_version": 1, "operations": ["get"]})
    };
    let mut credentials = vec![credential(
        "apikey:example-gateway",
        "openrouter",
        "gateway",
    )];
    let view = if has_platform_key {
        credentials.push(credential("apikey:example-openai", "openai", "apikey"));
        PLATFORM_VIEW
    } else {
        GATEWAY_VIEW
    };
    let mut listing = decode_list_scoped_reply(json!({"result": {
        "view": view, "credentials": credentials, "grant_tuples": []
    }}))
    .unwrap();
    listing.grant_tuples = crate::broca_credentials::every_permission();
    listing
}

fn locked() -> CredentialResolverError {
    decode_list_scoped_reply(json!({"result": {"error": {
        "class": "transient", "code": "vault_locked", "message": "vault locked"
    }}}))
    .unwrap_err()
}

type Event = Result<WatchNotice, ScopedWatchOutcome>;
type OpenReply = Result<mpsc::UnboundedReceiver<Event>, CredentialResolverError>;
type ListReply = Result<ScopedCredentialListing, CredentialResolverError>;
type Request<T> = (Instant, oneshot::Sender<T>);

struct StartupRoute {
    opens: mpsc::UnboundedSender<Request<OpenReply>>,
    lists: mpsc::UnboundedSender<Request<ListReply>>,
}

#[async_trait::async_trait]
impl Route for StartupRoute {
    async fn open(&self) -> Result<Box<dyn NoticeStream>, CredentialResolverError> {
        Ok(Box::new(FakeStream(startup_request(&self.opens).await?)))
    }

    async fn list(&self) -> ListReply {
        startup_request(&self.lists).await
    }
}

async fn startup_request<T>(requests: &mpsc::UnboundedSender<Request<T>>) -> T {
    let (reply, receive) = oneshot::channel();
    requests.send((Instant::now(), reply)).unwrap();
    receive.await.unwrap()
}

struct Startup {
    started: Instant,
    _scratch: cortexkit_test_support::ScratchDir,
    store: striatum_store::SqliteRouteStateStore,
    credentials: crate::SharedBrocaCredentials,
    state: SharedAccountQuota,
    opens: mpsc::UnboundedReceiver<Request<OpenReply>>,
    lists: mpsc::UnboundedReceiver<Request<ListReply>>,
    describe: crate::routing_v1::runners::DescribeCache,
    task: tokio::task::JoinHandle<()>,
}

impl Startup {
    fn new() -> Self {
        use striatum_core::RouteStateStore;

        let started = Instant::now();
        let scratch = cortexkit_test_support::ScratchDir::new("vault-watch-startup");
        let store = striatum_store::SqliteRouteStateStore::open(&striatum_store::dev_descriptor(
            "striatum",
            scratch.path().join("store.db").to_string_lossy(),
        ))
        .unwrap();
        let fact = crate::tests::fact("openai", MODEL);
        store
            .upsert_fact(&fact, striatum_core::FactSource::Seed)
            .unwrap();
        let snapshot = crate::fusiform_catalog::decode_catalog_get(
            &serde_json::to_vec(&json!({"catalog_version": 1, "resolved_at_ms": 123,
                "models": {format!("openai/{MODEL}"): {"existence": "present", "capability.tool_call": true}}
            }))
            .unwrap(),
        )
        .unwrap();
        let (updates, cursor) = snapshot.parts();
        store.apply_fusiform_catalog(updates, cursor).unwrap();

        let mut credentials = crate::BrocaCredentials::default();
        credentials.catalog_snapshot = Some(snapshot);
        credentials.publish_billing_catalog(
            crate::fusiform_catalog::PlaneCatalog::ordinary_test_catalog(&[fact]),
        );
        credentials.apply_listing(&startup_listing(false), STARTUP_NOW - 3600_000);
        credentials.note_restored(STARTUP_NOW);
        let mut describe = crate::routing_v1::runners::DescribeCache::default();
        describe.catalog(
            &json!([{"module_id": RUNNER, "nonce_verified": true,
                "role_declarations": {"routing/v1": {"runner": {
                    "follows_account_choice": true, "harnesses": [FIRST, SECOND]
                }}}
            }]),
            &[],
            &mut credentials,
            STARTUP_NOW as i64,
        );
        let credentials = Arc::new(Mutex::new(credentials));
        let state = Arc::new(Mutex::new(AccountQuotaState::default()));
        let (open, opens) = mpsc::unbounded_channel();
        let (list, lists) = mpsc::unbounded_channel();
        let task = tokio::spawn(run(
            Arc::new(StartupRoute {
                opens: open,
                lists: list,
            }),
            Arc::clone(&state),
            Arc::clone(&credentials),
            {
                let credentials = Arc::clone(&credentials);
                // Use the in-memory publication path so SQLite scheduling cannot
                // affect the watch timer. The picker still reads real catalog facts.
                move |reply: ListReply| {
                    let credentials = Arc::clone(&credentials);
                    async move {
                        let mut credentials = credentials.lock().unwrap();
                        match reply {
                            Ok(listing) => {
                                credentials.apply_listing(&listing, startup_now(started));
                                Some(listing.view)
                            }
                            Err(error) => {
                                credentials.note_failure(error);
                                None
                            }
                        }
                    }
                }
            },
        ));
        Self {
            started,
            _scratch: scratch,
            store,
            credentials,
            state,
            opens,
            lists,
            describe,
            task,
        }
    }

    async fn at(&self, seconds: u64) {
        let target = self.started + Duration::from_secs(seconds);
        assert!(Instant::now() <= target, "passed T+{seconds}s");
        tokio::time::advance(target - Instant::now()).await;
        tokio::task::yield_now().await;
    }

    async fn open_at(&mut self, seconds: u64) -> oneshot::Sender<OpenReply> {
        request_at(self.started, seconds, &mut self.opens).await
    }

    async fn list_at(&mut self, seconds: u64) -> oneshot::Sender<ListReply> {
        request_at(self.started, seconds, &mut self.lists).await
    }

    async fn list_reply_at(&mut self, seconds: u64, reply: ListReply) {
        self.list_at(seconds).await.send(reply).unwrap();
        self.at(seconds).await;
    }

    async fn open_stream_at(&mut self, seconds: u64) -> mpsc::UnboundedSender<Event> {
        let (events, stream) = mpsc::unbounded_channel();
        self.open_at(seconds).await.send(Ok(stream)).unwrap();
        events
    }

    fn no_requests(&mut self) {
        assert!(self.opens.try_recv().is_err(), "unexpected watch opening");
        assert!(self.lists.try_recv().is_err(), "unexpected Vault list read");
    }

    async fn locked_without_notices(&mut self) -> mpsc::UnboundedSender<Event> {
        let events = self.open_stream_at(0).await;
        self.list_reply_at(0, Err(locked())).await;
        assert_eq!(self.health().state, "awaiting_notice");
        assert_eq!(self.view(), GATEWAY_VIEW);
        events
    }

    async fn start_runner(&mut self) {
        self.at(10).await; // Vault unlocks, but there is no platform key yet.
        self.no_requests();
        self.at(20).await; // Vault gains a key, but there is no watch to signal it.
        self.no_requests();
        self.at(51).await;
        self.publish_runner_list(&[FIRST]);
    }

    fn assert_platform_model(&self) {
        let reply = self.picker();
        assert_eq!(reply["models"][0]["provider"], "openai", "{reply}");
        assert_eq!(reply["models"][0]["model"], MODEL, "{reply}");
        assert_eq!(reply["models"][0]["billing"], "per_token", "{reply}");
    }

    fn health(&self) -> Health {
        self.state.lock().unwrap().vault_watch.clone()
    }

    fn view(&self) -> String {
        self.credentials
            .lock()
            .unwrap()
            .listing_version()
            .unwrap()
            .0
            .to_owned()
    }

    fn publish_runner_list(&mut self, harnesses: &[&str]) {
        let lists: serde_json::Map<_, _> = harnesses
            .iter()
            .map(|name| {
                (
                    name.to_string(),
                    json!([{"provider": "openai", "models": [MODEL]}]),
                )
            })
            .collect();
        self.describe.reply(
            RUNNER,
            Some(
                &json!({"capabilities": [cortexkit_role_llm_runner::capabilities::SERVES],
                "serves": {"generation": harnesses.join("-"), "harnesses": lists}}),
            ),
            &mut self.credentials.lock().unwrap(),
            startup_now(self.started) as i64,
        );
    }

    fn picker(&self) -> serde_json::Value {
        let _clock = crate::routing_clock::InjectedClock::set(startup_now(self.started));
        let credentials = self.credentials.lock().unwrap();
        let reply = crate::head_choices::choices_for_harness(
            &self.store,
            &crate::config_overrides::LiveConfig::default(),
            &credentials,
            RUNNER,
            Some(SECOND),
        )
        .unwrap();
        crate::head_choices::follow_empty_answer(&reply, &credentials);
        reply
    }
}

impl Drop for Startup {
    fn drop(&mut self) {
        self.task.abort();
    }
}

fn startup_now(started: Instant) -> u64 {
    STARTUP_NOW + started.elapsed().as_millis() as u64
}

async fn request_at<T>(
    started: Instant,
    seconds: u64,
    requests: &mut mpsc::UnboundedReceiver<Request<T>>,
) -> oneshot::Sender<T> {
    let deadline = started + Duration::from_secs(seconds + 1);
    let (at, reply) = tokio::time::timeout_at(deadline, requests.recv())
        .await
        .unwrap_or_else(|_| panic!("no request by T+{seconds}s"))
        .unwrap();
    assert_eq!(at - started, Duration::from_secs(seconds));
    reply
}

#[tokio::test(start_paused = true)]
async fn startup_single_locked_failure_recovers_on_the_first_poll_without_a_notice() {
    let mut startup = Startup::new();
    let _events = startup.locked_without_notices().await;
    startup.start_runner().await;
    startup.at(59).await;
    startup.no_requests();

    startup.list_reply_at(60, Ok(startup_listing(true))).await;
    assert_eq!(startup.view(), PLATFORM_VIEW);
    assert_eq!(startup.health().state, "awaiting_notice");
    assert!(!startup.health().live);
    assert_eq!(
        startup.picker()["models"],
        json!([]),
        "the second runner list has not arrived"
    );

    startup.at(62).await;
    startup.publish_runner_list(&[FIRST, SECOND]);
    startup.assert_platform_model();
}

#[tokio::test(start_paused = true)]
async fn startup_stale_list_handle_leaves_the_picker_empty_until_120_seconds() {
    let mut startup = Startup::new();
    let _events = startup.locked_without_notices().await;
    startup.start_runner().await;
    // The locked read used a connected listing handle. Model the first poll
    // trying that stale handle after Vault closed it on unlock, independently
    // of the separate watch, which has produced no notice.
    startup
        .list_reply_at(
            60,
            Err(CredentialResolverError::transport("stale listing route")),
        )
        .await;
    startup.at(62).await;
    startup.publish_runner_list(&[FIRST, SECOND]);

    let runner_wake = startup
        .credentials
        .lock()
        .unwrap()
        .runner_logins_wake
        .clone();
    let take_runner_wake = || {
        let notified = runner_wake.notified();
        tokio::pin!(notified);
        notified.as_mut().enable()
    };
    // Applying the restored listing can already have woken the runners.
    take_runner_wake();
    for (second, wakes_runner) in [(64, true), (65, false), (118, true)] {
        startup.at(second).await;
        assert_eq!(startup.view(), GATEWAY_VIEW);
        let reply = startup.picker();
        assert_eq!(reply["models"], json!([]), "{reply}");
        assert_ne!(reply["empty"]["reason"], "list_pending", "{reply}");
        assert_eq!(
            take_runner_wake(),
            wakes_runner,
            "runner wake at T+{second}s"
        );
        tokio::task::yield_now().await;
        startup.no_requests();
    }
    startup.at(119).await;
    startup.no_requests();

    // The successful inventory retry does not depend on a live watch.
    startup.list_reply_at(120, Ok(startup_listing(true))).await;
    assert_eq!(startup.view(), PLATFORM_VIEW);
    assert!(!startup.health().live);
    startup.assert_platform_model();
}

#[tokio::test(start_paused = true)]
async fn startup_goodbye_before_the_first_key_forces_a_read_and_one_second_reconnect() {
    let mut startup = Startup::new();
    let events = startup.locked_without_notices().await;
    startup.at(10).await;
    assert_eq!(startup.health().state, "awaiting_notice");
    events
        .send(Err(ScopedWatchOutcome::TransportLost(
            CredentialResolverError::transport("route closed"),
        )))
        .unwrap();
    startup.list_reply_at(10, Ok(startup_listing(false))).await;
    startup.no_requests();
    let _events = startup.open_stream_at(11).await;
    startup.at(20).await;
    startup.no_requests();
    startup.at(51).await;
    startup.publish_runner_list(&[FIRST]);
    startup.at(62).await;
    startup.publish_runner_list(&[FIRST, SECOND]);
    assert_eq!(startup.picker()["models"], json!([]));
    startup.at(69).await;
    assert_eq!(startup.view(), GATEWAY_VIEW);
    startup.no_requests();

    startup.list_reply_at(70, Ok(startup_listing(true))).await;
    startup.assert_platform_model();
    startup.no_requests();
}

#[tokio::test(start_paused = true)]
async fn startup_vault_wake_during_a_doomed_poll_does_not_queue_another_read() {
    let mut startup = Startup::new();
    let _events = startup.locked_without_notices().await;
    startup.start_runner().await;
    let doomed = startup.list_at(60).await;
    startup.at(62).await;
    startup.publish_runner_list(&[FIRST, SECOND]);
    startup.at(64).await;
    startup
        .credentials
        .lock()
        .unwrap()
        .vault_list_wake
        .notify_one();
    startup.at(65).await;
    doomed
        .send(Err(CredentialResolverError::unavailable()))
        .unwrap();
    startup.at(65).await;
    startup.no_requests();
    assert_eq!(startup.picker()["models"], json!([]));

    startup.at(124).await;
    startup.no_requests();
    assert_eq!(startup.view(), GATEWAY_VIEW);
    startup.list_reply_at(125, Ok(startup_listing(true))).await;
    startup.assert_platform_model();
}

#[tokio::test(start_paused = true)]
async fn startup_healthy_watch_sees_the_first_key_before_the_runner_lists_arrive() {
    let mut startup = Startup::new();
    let events = startup.locked_without_notices().await;
    startup.at(10).await;
    events.send(Ok(notice("epoch-a", 1, GATEWAY_VIEW))).unwrap();
    startup.list_reply_at(10, Ok(startup_listing(false))).await;
    startup.at(20).await;
    startup.no_requests();
    events
        .send(Ok(notice("epoch-a", 2, PLATFORM_VIEW)))
        .unwrap();
    startup.list_reply_at(20, Ok(startup_listing(true))).await;
    assert_eq!(startup.view(), PLATFORM_VIEW);
    let health = startup.health();
    assert!(health.live);
    assert_eq!(health.last_seq, Some(2));
    assert_eq!(health.listing_poll_secs, 900);

    startup.at(51).await;
    startup.publish_runner_list(&[FIRST]);
    assert_eq!(startup.picker()["models"], json!([]));
    startup.at(62).await;
    startup.publish_runner_list(&[FIRST, SECOND]);
    startup.assert_platform_model();
    startup.no_requests();
}

#[tokio::test(start_paused = true)]
async fn retry_transient_watch_open_errors_without_restarting_inventory_polling() {
    let mut startup = Startup::new();
    startup.open_at(0).await.send(Err(locked())).unwrap();
    startup.list_reply_at(0, Err(locked())).await;
    assert_eq!(startup.health().state, "reconnecting");
    startup
        .open_at(1)
        .await
        .send(Err(CredentialResolverError::transport(
            "opening route closed",
        )))
        .unwrap();

    let events = startup.open_stream_at(3).await;
    startup.at(59).await;
    startup.no_requests();
    assert_eq!(startup.health().state, "awaiting_notice");
    startup
        .list_reply_at(
            60,
            Err(CredentialResolverError::transport("stale listing route")),
        )
        .await;
    startup.at(61).await;
    events
        .send(Ok(notice("epoch-a", 1, PLATFORM_VIEW)))
        .unwrap();
    startup.list_reply_at(61, Ok(startup_listing(true))).await;
    assert_eq!(startup.view(), PLATFORM_VIEW);
    assert!(startup.health().live);
}

#[tokio::test(start_paused = true)]
async fn retry_locked_startup_until_the_watch_notices_the_first_key() {
    let mut startup = Startup::new();
    let mut events = startup.locked_without_notices().await;
    for (at, next) in [(0, 1), (1, 3), (3, 7), (7, 15)] {
        events
            .send(Err(ScopedWatchOutcome::Refused(locked())))
            .unwrap();
        startup.at(at).await;
        startup.no_requests();
        assert_eq!(startup.health().state, "reconnecting");
        events = startup.open_stream_at(next).await;
    }

    // The first notice after unlock requires a fresh list even though the
    // digest matches the restored gateway listing and that poll is not due.
    events.send(Ok(notice("epoch-a", 1, GATEWAY_VIEW))).unwrap();
    startup
        .list_reply_at(
            15,
            Err(CredentialResolverError::transport("stale listing route")),
        )
        .await;
    startup.list_reply_at(16, Ok(startup_listing(false))).await;
    startup.at(20).await;
    events
        .send(Ok(notice("epoch-a", 2, PLATFORM_VIEW)))
        .unwrap();
    startup.list_reply_at(20, Ok(startup_listing(true))).await;
    assert_eq!(startup.view(), PLATFORM_VIEW);
    assert!(startup.health().live);
    startup.at(51).await;
    startup.publish_runner_list(&[FIRST]);
    startup.at(62).await;
    startup.publish_runner_list(&[FIRST, SECOND]);
    startup.assert_platform_model();
    startup.no_requests();

    // The first live notice reset the watch backoff: this real loss reopens
    // after one second, not at the cap reached during the locked startup.
    events
        .send(Err(ScopedWatchOutcome::TransportLost(
            CredentialResolverError::transport("watch route closed"),
        )))
        .unwrap();
    startup.list_reply_at(62, Ok(startup_listing(true))).await;
    let _events = startup.open_stream_at(63).await;
}

#[tokio::test(start_paused = true)]
async fn retry_unchanging_locked_watch_at_the_cap_without_extra_list_reads() {
    let mut startup = Startup::new();
    let mut events = startup.locked_without_notices().await;
    for (at, next) in [
        (0, 1),
        (1, 3),
        (3, 7),
        (7, 15),
        (15, 30),
        (30, 45),
        (45, 60),
    ] {
        events
            .send(Err(ScopedWatchOutcome::Refused(locked())))
            .unwrap();
        startup.at(at).await;
        startup.no_requests();
        events = startup.open_stream_at(next).await;
    }
    startup.list_reply_at(60, Err(locked())).await;
    events
        .send(Err(ScopedWatchOutcome::Refused(locked())))
        .unwrap();
    startup.at(60).await;
    startup.at(74).await;
    startup.no_requests();
    let _events = startup.open_stream_at(75).await;
    assert_eq!(startup.view(), GATEWAY_VIEW);
    assert!(!startup.health().live);
}

#[tokio::test(start_paused = true)]
async fn retry_first_live_listing_at_the_cap_and_coalesce_notices() {
    let mut startup = Startup::new();
    let events = startup.locked_without_notices().await;
    startup.at(10).await;
    events.send(Ok(notice("epoch-a", 1, GATEWAY_VIEW))).unwrap();
    for at in [10, 11, 13, 17] {
        startup
            .list_reply_at(
                at,
                Err(CredentialResolverError::transport("stale listing route")),
            )
            .await;
    }
    startup.at(20).await;
    events
        .send(Ok(notice("epoch-a", 2, PLATFORM_VIEW)))
        .unwrap();
    startup.at(24).await;
    startup.no_requests();

    startup
        .list_reply_at(
            25,
            Err(CredentialResolverError::transport("stale listing route")),
        )
        .await;
    startup
        .list_reply_at(
            40,
            Err(CredentialResolverError::transport("stale listing route")),
        )
        .await;
    let retry = startup.list_at(55).await;
    startup.at(56).await;
    let mut current = startup_listing(true);
    current.view = "platform-updated".into();
    events
        .send(Ok(notice("epoch-a", 3, &current.view)))
        .unwrap();
    startup.at(57).await;
    assert_eq!(startup.health().last_seq, Some(3));
    retry.send(Ok(current)).unwrap();
    startup.at(57).await;
    startup.no_requests();
    assert_eq!(startup.view(), "platform-updated");
    assert!(startup
        .credentials
        .lock()
        .unwrap()
        .listing_is_fresh(u64::MAX));
    startup.at(62).await;
    startup.publish_runner_list(&[FIRST, SECOND]);
    startup.assert_platform_model();
    startup.at(118).await;
    startup.no_requests();
    assert_eq!(startup.health().listing_poll_secs, 900);
}

#[tokio::test(start_paused = true)]
async fn retry_first_live_listing_returns_to_poll_cadence_on_disconnect() {
    let mut startup = Startup::new();
    let events = startup.locked_without_notices().await;
    startup.at(10).await;
    events.send(Ok(notice("epoch-a", 1, GATEWAY_VIEW))).unwrap();
    startup.list_reply_at(10, Err(locked())).await;
    events
        .send(Err(ScopedWatchOutcome::TransportLost(
            CredentialResolverError::transport("watch route closed"),
        )))
        .unwrap();
    startup
        .list_reply_at(
            10,
            Err(CredentialResolverError::transport("stale listing route")),
        )
        .await;
    let _events = startup.open_stream_at(11).await;
    startup.at(69).await;
    startup.no_requests();
    startup.list_reply_at(70, Ok(startup_listing(true))).await;
    assert_eq!(startup.view(), PLATFORM_VIEW);
    assert_eq!(startup.health().listing_poll_secs, 60);
}

#[tokio::test(start_paused = true)]
async fn retry_first_live_listing_is_cancelled_when_a_notice_confirms_the_view() {
    let mut startup = Startup::new();
    let events = startup.locked_without_notices().await;
    startup.at(20).await;
    events.send(Ok(notice("epoch-a", 1, GATEWAY_VIEW))).unwrap();
    startup.list_reply_at(20, Ok(startup_listing(true))).await;
    assert!(!startup
        .credentials
        .lock()
        .unwrap()
        .listing_is_fresh(u64::MAX));

    events
        .send(Ok(notice("epoch-a", 2, PLATFORM_VIEW)))
        .unwrap();
    startup.at(20).await;
    assert!(startup
        .credentials
        .lock()
        .unwrap()
        .listing_is_fresh(u64::MAX));
    startup.at(22).await;
    startup.no_requests();
}

#[tokio::test(start_paused = true)]
async fn retry_does_not_restart_refused_or_unsupported_watches() {
    for (outcome, state) in [
        (
            ScopedWatchOutcome::Refused(CredentialResolverError::new(
                cortexkit_claustrum_client::CredentialErrorClass::Permanent,
                "watch not allowed",
            )),
            "refused",
        ),
        (ScopedWatchOutcome::Unsupported, "unsupported"),
    ] {
        let mut startup = Startup::new();
        let events = startup.locked_without_notices().await;
        events.send(Err(outcome)).unwrap();
        startup.list_reply_at(0, Err(locked())).await;
        assert_eq!(startup.health().state, state);
        startup.at(59).await;
        startup.no_requests();
        startup.list_reply_at(60, Ok(startup_listing(true))).await;
        startup.no_requests();
        assert_eq!(startup.health().state, state);
    }
}
