use super::*;
use tokio::{sync::broadcast, task::yield_now, time::advance};

const MS: Duration = Duration::from_millis(1);

#[test]
fn wire_sample_matches_sdk_subject_and_body() {
    let sample: serde_json::Value = serde_json::from_str(include_str!(
        "../fixtures/preferences-changed-v1/live-hint.json"
    ))
    .unwrap();
    let names =
        cortexkit_bus_naming::AccountNames::derive("box_0123456789abcdef0123456789abcdef").unwrap();
    let subject = names
        .live_subject(crate::DEFAULT_MODULE_ID, KIND, VERSION)
        .unwrap();
    assert_eq!(sample["subject"], subject);
    assert_eq!(
        sample["body"].as_str().unwrap().as_bytes(),
        body("0123456789abcdef0123456789abcdef"),
    );
}

struct Bus {
    change: Wake,
    state: watch::Sender<ConnectionState>,
    _replacement: watch::Sender<u64>,
    delivered: broadcast::Sender<()>,
    task: tokio::task::JoinHandle<()>,
}

impl Bus {
    async fn start(state: ConnectionState) -> Self {
        let (change, mut changes) = Wake::for_test();
        let (state, states) = watch::channel(state);
        let (_replacement, replacements) = watch::channel(0);
        let (delivered, _) = broadcast::channel(8);
        let tx = delivered.clone();
        let task = tokio::spawn(async move {
            publish_connected(&mut changes, states, replacements, || async {
                let _ = tx.send(());
            })
            .await;
        });
        yield_now().await;
        Self {
            change,
            state,
            _replacement,
            delivered,
            task,
        }
    }

    async fn change(&self) {
        self.change.changed();
        yield_now().await;
    }
}

impl Drop for Bus {
    fn drop(&mut self) {
        self.task.abort();
    }
}

pub(crate) struct Hints {
    bus: Bus,
    received: broadcast::Receiver<()>,
}

impl Hints {
    pub(crate) async fn start() -> Self {
        let bus = Bus::start(ConnectionState::Connected).await;
        let received = bus.delivered.subscribe();
        Self { bus, received }
    }

    pub(crate) fn wake(&self) -> Wake {
        self.bus.change.clone()
    }

    pub(crate) async fn next(&mut self, reason: &str) {
        assert_eq!(
            tokio::time::timeout(Duration::from_secs(5), self.received.recv()).await,
            Ok(Ok(())),
            "no supply hint for {reason}",
        );
    }

    pub(crate) async fn none(&mut self) {
        assert!(
            tokio::time::timeout(2 * QUIET, self.received.recv())
                .await
                .is_err(),
            "unexpected supply hint"
        );
    }
}

async fn tick(duration: Duration) {
    advance(duration).await;
    yield_now().await;
}

fn assert_no_hint(rx: &mut broadcast::Receiver<()>) {
    assert_eq!(rx.try_recv(), Err(broadcast::error::TryRecvError::Empty));
}

#[tokio::test(start_paused = true)]
async fn bursts_wait_for_quiet_but_continuous_changes_hit_the_cap() {
    let bus = Bus::start(ConnectionState::Connected).await;
    let mut rx = bus.delivered.subscribe();
    bus.change().await;
    tick(QUIET - MS).await;
    assert_no_hint(&mut rx);
    bus.change().await;
    tick(QUIET - MS).await;
    assert_no_hint(&mut rx);
    tick(2 * MS).await;
    assert_eq!(rx.try_recv(), Ok(()));

    bus.change().await;
    for _ in 0..9 {
        tick(Duration::from_millis(100)).await;
        bus.change().await;
        assert_no_hint(&mut rx);
    }
    tick(Duration::from_millis(100) + MS).await;
    assert_eq!(rx.try_recv(), Ok(()));
    tick(CAP).await;
    assert_no_hint(&mut rx);
}

#[tokio::test(start_paused = true)]
async fn late_subscribers_get_only_new_hints() {
    let bus = Bus::start(ConnectionState::Connected).await;
    bus.change().await;
    tick(QUIET + MS).await;
    let mut rx = bus.delivered.subscribe();
    tick(CAP).await;
    assert_no_hint(&mut rx);
    bus.change().await;
    tick(QUIET + MS).await;
    assert_eq!(rx.try_recv(), Ok(()));
}

#[tokio::test(start_paused = true)]
async fn reconnect_drops_both_pending_and_offline_changes() {
    let bus = Bus::start(ConnectionState::Connected).await;
    let mut rx = bus.delivered.subscribe();
    bus.change().await;
    bus.state
        .send_replace(ConnectionState::Reconnecting { since_unix_ms: 1 });
    bus.change().await;
    tick(CAP).await;
    assert_no_hint(&mut rx);
    bus.state.send_replace(ConnectionState::Connected);
    tick(CAP).await;
    assert_no_hint(&mut rx);
    bus.change().await;
    tick(QUIET + MS).await;
    assert_eq!(rx.try_recv(), Ok(()));
}
