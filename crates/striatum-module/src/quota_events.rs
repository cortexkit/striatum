//! Quota delivery uses insula's body-by-key notices; snapshots recover missing history.
use std::{
    collections::{BTreeMap, HashMap, HashSet},
    path::PathBuf,
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};

use cortexkit_bus_trait::{ContentDigest, Message, StreamCursor};
use serde::{Deserialize, Serialize};
use serde_json::{json, value::RawValue, Value};

use crate::{
    account_quota, quota_bus,
    quota_consumer::{QuotaConsumer, QuotaConsumerError},
    repeated_failures::RepeatedFailures,
    SharedQuotaCache, SharedStore,
};

const FALLBACK_INTERVAL: Duration = Duration::from_secs(60);
const BACKSTOP_INTERVAL: Duration = Duration::from_secs(600);
const REDELIVERY_DELAY: Duration = Duration::from_secs(30);

#[derive(Clone, Default, Serialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct ConsumerHealth {
    pub attached: bool,
    pub lag: Option<u64>,
    pub ack_pending: Option<usize>,
    pub last_error: Option<String>,
    pub route_facts: crate::route_facts::Health,
}

struct SnapshotSchedule {
    attached: bool,
    next: Instant,
    /// Full reads that failed in a row.
    failures: u32,
}

impl SnapshotSchedule {
    fn new(now: Instant) -> Self {
        Self {
            attached: false,
            next: now,
            failures: 0,
        }
    }
    fn set_attached(&mut self, attached: bool, now: Instant) {
        if self.attached != attached {
            self.attached = attached;
            // A lost binding may follow a long event-only period. Recover a
            // fresh snapshot now rather than retaining the ten-minute deadline.
            self.next = now;
            crate::info_operator(format!(
                "[striatum] quota source={}",
                if attached {
                    "insula events (10m snapshot backstop)"
                } else {
                    "usage.get fallback (60s)"
                }
            ));
        }
    }
    fn observe_binding(
        &mut self,
        cache: &SharedQuotaCache,
        reconnect: &mut quota_bus::reconnect::Backoff,
        now: Instant,
    ) {
        self.set_attached(observe_binding(cache, reconnect, now), now);
    }
    fn due(&self, now: Instant) -> bool {
        now >= self.next
    }
    fn completed(&mut self, now: Instant, success: bool) {
        self.next = now
            + match (success, self.attached) {
                (true, true) => BACKSTOP_INTERVAL,
                (true, false) => FALLBACK_INTERVAL,
                (false, false) => crate::QUOTA_RETRY_INTERVAL,
                // Events replace single readings, not the full read that
                // failed: accounts without an event would stay unread until
                // the ten-minute backstop. The wait doubles up to the normal
                // poll, because Usage Limits may not be installed at all.
                (false, true) => crate::QUOTA_RETRY_INTERVAL
                    .saturating_mul(1 << self.failures.min(5))
                    .min(FALLBACK_INTERVAL),
            };
        self.failures = if success { 0 } else { self.failures + 1 };
    }
}

#[derive(Clone)]
struct LiveQuota {
    cache: SharedQuotaCache,
    accounts: account_quota::SharedAccountQuota,
    store: SharedStore,
    snapshot_baseline: Arc<Mutex<InventoryCoverage>>,
    supply: Arc<Mutex<crate::supply_changed::FirstReadings>>,
}

struct CommittedQuota {
    cache: crate::QuotaCache,
    baseline: Option<InventoryCoverage>,
    updated: Option<ReadingKey>,
    first_readings: Vec<crate::supply_changed::ReadingKey>,
    reopened: bool,
}

#[derive(Default)]
struct InventoryCoverage {
    entries: HashMap<ReadingKey, InventoryReading>,
    complete: HashSet<String>,
}

struct InventoryReading {
    entry: crate::ProviderUsage,
    person: Option<String>,
    watermark: Option<(String, u64)>,
}

fn sample_watermark(body: &Value) -> Option<(&str, u64)> {
    Some((
        body["epoch"].as_str().filter(|epoch| !epoch.is_empty())?,
        body["seq"].as_u64().filter(|&seq| seq != 0)?,
    ))
}

type ReadingKey = (String, Option<String>);

fn reading_key(entry: &crate::ProviderUsage) -> ReadingKey {
    (
        entry.provider.clone(),
        entry.account_identity().map(str::to_owned),
    )
}

/// Let each fresh reading take over the cached windows of its login that go by
/// another key. Usage Limits can name a login by its account or only by its
/// credential, and one login must not count twice in a pick. A window moves to
/// the new key instead of being dropped, because the merge may have to keep it
/// as the last good one when the fresh reading is an error.
fn follow_renamed_logins(
    cache: &mut crate::QuotaCache,
    accounts: &account_quota::AccountQuotaState,
    fresh: &[crate::ProviderUsage],
) {
    for reading in fresh {
        let Some(account) = accounts.account_of(reading) else {
            continue;
        };
        let key = crate::quota_cache_key(reading);
        let mut held = cache
            .windows
            .iter()
            .any(|window| crate::quota_cache_key(window) == key);
        let degraded = &mut cache.retained_degraded_since_ms;
        cache.windows.retain_mut(|window| {
            if window.provider != reading.provider || accounts.account_of(window) != Some(account) {
                return true;
            }
            let old_key = crate::quota_cache_key(window);
            if old_key == key {
                return true;
            }
            let degraded_since = degraded.remove(&old_key);
            if held {
                return false;
            }
            held = true;
            window.account.clone_from(&reading.account);
            window.credential_ref.clone_from(&reading.credential_ref);
            if let Some(since) = degraded_since {
                degraded.insert(key.clone(), since);
            }
            true
        });
    }
}

/// Generations belong to one live cache, not the persisted snapshot format.
/// Only flush workers take `written_generation`; request readers never do.
#[derive(Clone, Default)]
pub(super) struct SnapshotPersistence {
    publication_generation: u64,
    written_generation: Arc<Mutex<u64>>,
}

struct PendingSnapshot {
    windows: Vec<crate::ProviderUsage>,
    observed_at_ms: u64,
    generation: u64,
    written_generation: Arc<Mutex<u64>>,
}

impl LiveQuota {
    /// Both event bodies and full replies commit their reading log and account
    /// poll together. The periodically flushed quota cache is only a boot bridge.
    fn commit_body(&self, body: &[u8], incremental: bool) -> Result<CommittedQuota, String> {
        let mut envelope: Value = serde_json::from_slice(body).map_err(|e| e.to_string())?;
        self.place_seat_readings(&mut envelope)?;
        let windows = crate::quota_consumer::decode_usage_result(&envelope["result"])
            .map_err(|e| e.to_string())?;
        let mut cache = self
            .cache
            .lock()
            .map_err(|_| "quota cache poisoned")?
            .clone();
        // Listing refreshes and learned bindings replace the same persisted
        // roster. Serialize those writers without holding the request cache lock.
        let gate = self
            .accounts
            .lock()
            .map_err(|_| "account cache poisoned")?
            .roster_write_gate
            .clone();
        let _write = gate.lock().map_err(|_| "vault roster writer poisoned")?;
        // Stage readings and pace together so neither is published on a store failure.
        let mut accounts = {
            let accounts = self.accounts.lock().map_err(|_| "account cache poisoned")?;
            account_quota::AccountQuotaState {
                readings: accounts.readings.clone(),
                recent_pace: accounts.recent_pace.clone(),
                identity_aliases: accounts.identity_aliases.clone(),
                credential_identities: accounts.credential_identities.clone(),
                roster: accounts.roster.clone(),
                binding_listing: accounts.binding_listing.clone(),
                seat_accounts: accounts.seat_accounts.clone(),
                credential_orgs: accounts.credential_orgs.clone(),
                catalog_providers: accounts.catalog_providers.clone(),
                ..Default::default()
            }
        };
        let at_ms = crate::now_ms();
        // A single account event cannot replace the entire restored snapshot.
        if incremental {
            cache.restored_from_ms = None;
        }
        let mut decoded = account_quota::decode_usage_envelope_value(&envelope)?;
        let binding = account_quota::bindings::stage_new_bindings(&mut accounts, &decoded);
        let discarded = account_quota::choose_usage_readings(&accounts, &mut decoded);
        let updated = incremental
            .then(|| windows.first().map(reading_key))
            .flatten();
        let baseline = (!incremental).then(|| InventoryCoverage {
            entries: windows
                .iter()
                .zip(envelope["result"].as_array().unwrap())
                .enumerate()
                .filter_map(|(position, (entry, raw))| {
                    let key = reading_key(entry);
                    // A login listed under two keys has one reading, and a later
                    // notice under either key is measured against that one. Its
                    // sequence number still belongs to the key it came with.
                    let kept = discarded.get(&position).map(|&kept| &windows[kept]);
                    if kept.is_some_and(|kept| reading_key(kept) == key) {
                        return None;
                    }
                    Some((
                        key,
                        InventoryReading {
                            entry: kept.unwrap_or(entry).clone(),
                            person: raw["personId"].as_str().map(str::to_owned),
                            watermark: sample_watermark(raw)
                                .map(|(epoch, seq)| (epoch.to_owned(), seq)),
                        },
                    ))
                })
                .collect(),
            // An undecodable row could be the missing account. The account
            // merge also declines to mark omitted readings removed in that case.
            complete: if decoded.undecodable_entries.is_empty() {
                decoded.complete_providers.iter().cloned().collect()
            } else {
                HashSet::new()
            },
        });
        let (rows, completeness) =
            account_quota::apply_decoded_usage_reply(&mut accounts, decoded, at_ms as i64);
        let windows: Vec<_> = windows
            .into_iter()
            .enumerate()
            .filter_map(|(position, entry)| (!discarded.contains_key(&position)).then_some(entry))
            .collect();
        let log_rows = crate::quota_reading_rows(self.store.as_ref(), &windows, at_ms)?;
        follow_renamed_logins(&mut cache, &accounts, &windows);
        if let Some(coverage) = &baseline {
            // Only a complete inventory can say a login left. Keep listed
            // degraded rows eligible for last-good windows in the merge below.
            let degraded = &mut cache.retained_degraded_since_ms;
            cache.windows.retain(|entry| {
                let keep = !coverage.complete.contains(&entry.provider)
                    || coverage.entries.contains_key(&reading_key(entry));
                if !keep {
                    degraded.remove(&crate::quota_cache_key(entry));
                }
                keep
            });
        }
        crate::apply_quota_refresh(&mut cache, windows, at_ms);
        self.store
            .apply_quota_delta(&log_rows, &rows, &completeness)
            .map_err(|e| e.to_string())?;
        if let Some(binding) = &binding {
            crate::account_writer::put_account_vault_roster(&self.store, binding)
                .map_err(|e| e.to_string())?;
        }
        let mut live = self.accounts.lock().map_err(|_| "account cache poisoned")?;
        // Check the old reading against the vault that published it, before
        // any bindings learned from this reply replace that vault.
        let next_bindings = if binding.is_some() { &accounts } else { &live };
        let reopened = rows.iter().any(|row| {
            let key = (row.provider.clone(), row.account_id.clone());
            live.readings
                .readings
                .get(&key)
                .zip(accounts.readings.readings.get(&key))
                .is_some_and(|(old, new)| {
                    live.reading_reopened(next_bindings, old, new, at_ms as i64)
                })
        });
        if binding.is_some() {
            live.roster = accounts.roster;
            live.credential_identities = accounts.credential_identities;
            live.provider_mappings = accounts.provider_mappings;
            account_quota::bindings::log_inferred_accounts(&mut live);
        }
        // A listing can carry the just-committed readings as soon as it
        // takes the roster gate, so publish them before releasing that gate.
        let previous = std::mem::replace(&mut live.readings, accounts.readings);
        live.publish_stable_readings(
            Some(&previous),
            Some(&rows),
            binding.is_some(),
            at_ms as i64,
        );
        live.recent_pace = accounts.recent_pace;
        live.last_insula_error = None;
        // A single account's event doesn't carry this member; its absence
        // there says nothing.
        if !incremental {
            live.saved_resets.observe_usage(&envelope);
        }
        let first_readings =
            self.first_readings(&live, &previous, &rows, incremental, at_ms as i64)?;
        Ok(CommittedQuota {
            cache,
            baseline,
            updated,
            first_readings,
            reopened,
        })
    }

    fn first_readings(
        &self,
        live: &account_quota::AccountQuotaState,
        previous: &account_quota::AccountReadings,
        rows: &[striatum_store::PersistedAccountReading],
        incremental: bool,
        now: i64,
    ) -> Result<Vec<crate::supply_changed::ReadingKey>, String> {
        let supply = self.supply.lock().map_err(|_| "quota supply poisoned")?;
        let starting = !incremental && !supply.loaded();
        let usable = |key: &crate::supply_changed::ReadingKey,
                      reading: &account_quota::StoredReading| {
            let provider = reading.routing_provider()?;
            let account = (provider.to_owned(), reading.account_id.clone());
            if supply.seen(&account)
                || (!starting
                    && previous.readings.get(key).is_some_and(|old| {
                        old.entry == reading.entry
                            && old.tombstoned_at_ms == reading.tombstoned_at_ms
                    }))
            {
                return None;
            }
            let verdict = live.stable_verdict(key, reading);
            (!verdict.tombstoned && !verdict.binding_conflict && reading.usable_for_supply(now))
                .then_some(account)
        };
        let readings = &live.readings.readings;
        if starting {
            // The first complete publication includes any usable last-good
            // readings carried from disk as well as today's inventory.
            return Ok(readings
                .iter()
                .filter_map(|(key, reading)| usable(key, reading))
                .collect());
        }
        Ok(rows
            .iter()
            .filter_map(|row| {
                let key = (row.provider.clone(), row.account_id.clone());
                let reading = readings.get(&key)?;
                usable(&key, reading)
            })
            .collect())
    }

    fn publish(&self, committed: CommittedQuota) -> Result<(), String> {
        let mut cache = self.cache.lock().map_err(|_| "quota cache poisoned")?;
        let mut baseline = self
            .snapshot_baseline
            .lock()
            .map_err(|_| "quota baseline poisoned")?;
        // Delivery health can change during the store job.
        let consumer = cache.consumer.clone();
        let mut persistence = cache.snapshot_persistence.clone();
        persistence.publication_generation = persistence
            .publication_generation
            .checked_add(1)
            .ok_or("quota publication generation exhausted")?;
        *cache = committed.cache;
        cache.consumer = consumer;
        cache.snapshot_persistence = persistence;
        let complete = committed.baseline.is_some();
        if let Some(coverage) = committed.baseline {
            *baseline = coverage;
        } else if let Some(key) = committed.updated {
            // A newer event has replaced this account. Equality with the old
            // inventory no longer establishes that a later event is redundant.
            baseline.entries.remove(&key);
        }
        drop(baseline);
        drop(cache);
        self.supply
            .lock()
            .map_err(|_| "quota supply poisoned")?
            .publish(committed.first_readings, committed.reopened, complete);
        Ok(())
    }

    async fn store_body(&self, body: Vec<u8>, incremental: bool) -> Result<(), String> {
        let live = self.clone();
        #[cfg(test)]
        let test_thread = crate::TestThreadState::capture();
        let committed = crate::stage_timing::spawn_job_blocking(move || {
            #[cfg(test)]
            let _test_thread = test_thread.install();
            live.commit_body(&body, incremental)
        })
        .await
        .map_err(|e| e.to_string())??;
        // Publish on the consumer task, not in the detached blocking job. A
        // clean shutdown aborts delivery before taking its final cache snapshot.
        self.publish(committed)
    }

    /// Key every reading by routing's account for its sign-in before the
    /// inventory, cache, history and account readings see it, so a split
    /// workspace's seats each keep their own reading everywhere.
    fn place_seat_readings(&self, envelope: &mut Value) -> Result<(), String> {
        let seats = self
            .accounts
            .lock()
            .map_err(|_| "account cache poisoned")?
            .seat_accounts
            .clone();
        let now_ms = crate::now_ms();
        if let Some(rows) = envelope.get_mut("result").and_then(Value::as_array_mut) {
            rows.retain_mut(|row| seats.place_reading(row, now_ms));
        }
        Ok(())
    }

    /// The incremental-notice form of `place_seat_readings`; `None` drops it.
    fn place_seat_reading(&self, mut body: Value) -> Result<Option<Value>, String> {
        let keep = self
            .accounts
            .lock()
            .map_err(|_| "account cache poisoned")?
            .seat_accounts
            .place_reading(&mut body, crate::now_ms());
        Ok(keep.then_some(body))
    }

    #[cfg(test)]
    fn store(&self, body: &[u8], incremental: bool) -> Result<(), String> {
        self.publish(self.commit_body(body, incremental)?)
    }

    /// Compare producer observations, never routing's receipt time or opaque epoch order.
    fn covered_by_snapshot(&self, body: &Value, after_recovery: bool) -> Result<bool, String> {
        let entry = serde_json::from_value::<crate::ProviderUsage>(body.clone()).ok();
        let key = entry.as_ref().map(reading_key).unwrap_or_else(|| {
            (
                body["provider"].as_str().unwrap_or_default().to_owned(),
                body["account"]
                    .as_str()
                    .or_else(|| body["credentialRef"].as_str())
                    .map(str::to_owned),
            )
        });
        let mut baseline = self
            .snapshot_baseline
            .lock()
            .map_err(|_| "quota baseline poisoned")?;
        let Some(previous) = baseline.entries.get(&key) else {
            // Only the notice already in hand is known to predate this absence.
            // Committing its sequence also fences older notices for that account.
            return Ok(after_recovery && baseline.complete.contains(&key.0));
        };
        // Even a single seat starts a new sequence when the vault first
        // supplies a person ID, without changing its workspace or epoch.
        let same_sequence = previous
            .watermark
            .as_ref()
            .filter(|_| previous.person.as_deref() == body["personId"].as_str())
            .zip(sample_watermark(body))
            .filter(|((epoch, _), (incoming, _))| epoch == incoming);
        if let Some(((_, watermark), (_, seq))) = same_sequence {
            if seq <= *watermark {
                return Ok(true);
            }
        }
        if entry.as_ref() == Some(&previous.entry) {
            baseline.entries.remove(&key);
            return Ok(true);
        }
        let snapshot_is_later = previous
            .entry
            .fetched_at
            .as_deref()
            .and_then(striatum_core::quota_extract::parse_rfc3339_ms)
            .zip(
                body["fetchedAt"]
                    .as_str()
                    .and_then(striatum_core::quota_extract::parse_rfc3339_ms),
            )
            .is_some_and(|(snapshot, event)| snapshot > event);
        // When notices are missing, read Insula's current inventory after
        // receiving the notice. That account reading supersedes the notice
        // unless the inventory has a lower sequence in the same epoch.
        Ok(snapshot_is_later || (after_recovery && same_sequence.is_none() && entry.is_some()))
    }

    fn sample_body(&self, mut body: Value) -> Result<Vec<u8>, String> {
        // Notices deliberately omit display metadata; retain it from the last inventory.
        if let (Some(provider), Some(account)) =
            (body["provider"].as_str(), body["account"].as_str())
        {
            let info = self
                .accounts
                .lock()
                .map_err(|_| "account cache poisoned")?
                .readings
                .readings
                .get(&(provider.to_owned(), account.to_owned()))
                .and_then(|r| r.entry.get("accountInfo"))
                .cloned();
            if let Some(info) = info {
                body["accountInfo"] = info;
            }
        }
        serde_json::to_vec(&json!({"result": [body]})).map_err(|e| e.to_string())
    }

    #[cfg(test)]
    fn store_sample(&self, body: Value) -> Result<(), String> {
        self.store(&self.sample_body(body)?, true)
    }

    fn attached(&self, attached: bool, error: Option<String>) {
        if let Ok(mut cache) = self.cache.lock() {
            if cache.consumer.attached != attached || cache.consumer.last_error != error {
                eprintln!(
                    "[striatum] quota source={}{}",
                    if attached {
                        "insula events (10m snapshot backstop)"
                    } else {
                        "usage.get fallback (60s)"
                    },
                    error.as_ref().map(|e| format!("; {e}")).unwrap_or_default()
                );
            }
            cache.consumer.attached = attached;
            cache.consumer.last_error = error;
            if !attached {
                cache.consumer.lag = None;
                cache.consumer.ack_pending = None;
                cache.consumer.route_facts.filters_ready = false;
            }
        }
    }
}

trait SampleSource {
    async fn fetch(&mut self, key: &str) -> Result<Vec<u8>, String>;
    async fn snapshot(&mut self) -> Result<Vec<u8>, QuotaConsumerError>;
}

#[cfg(test)]
pub(crate) fn store_test_samples(
    store: SharedStore,
    accounts: account_quota::SharedAccountQuota,
    samples: impl IntoIterator<Item = (i64, Value)>,
) {
    let live = LiveQuota {
        cache: Default::default(),
        accounts,
        store,
        snapshot_baseline: Default::default(),
        supply: Default::default(),
    };
    for (at, sample) in samples {
        let _clock = crate::InjectedClock::set(at as u64);
        live.store_sample(sample).unwrap();
    }
}

#[cfg(test)]
pub(crate) async fn store_test_snapshot(
    store: SharedStore,
    accounts: account_quota::SharedAccountQuota,
    body: Vec<u8>,
) {
    let live = LiveQuota {
        cache: Default::default(),
        accounts,
        store,
        snapshot_baseline: Default::default(),
        supply: Default::default(),
    };
    live.store_body(body, false).await.unwrap();
}

#[async_trait::async_trait]
trait InsulaRoute: Send {
    async fn fetch(
        &mut self,
        key: &str,
    ) -> Result<Vec<u8>, crate::quota_consumer::QuotaConsumerError>;
    async fn snapshot(&mut self) -> Result<Vec<u8>, crate::quota_consumer::QuotaConsumerError>;
}

#[async_trait::async_trait]
trait InsulaConnector: Send {
    async fn connect(
        &mut self,
    ) -> Result<Box<dyn InsulaRoute>, crate::quota_consumer::QuotaConsumerError>;
}

struct DaemonInsulaConnector {
    connection_file: PathBuf,
}

#[async_trait::async_trait]
impl InsulaConnector for DaemonInsulaConnector {
    async fn connect(
        &mut self,
    ) -> Result<Box<dyn InsulaRoute>, crate::quota_consumer::QuotaConsumerError> {
        Ok(Box::new(
            QuotaConsumer::connect(&self.connection_file).await?,
        ))
    }
}

#[async_trait::async_trait]
impl InsulaRoute for QuotaConsumer {
    async fn fetch(
        &mut self,
        key: &str,
    ) -> Result<Vec<u8>, crate::quota_consumer::QuotaConsumerError> {
        self.events_get_raw_on_open_route(key).await
    }

    async fn snapshot(&mut self) -> Result<Vec<u8>, crate::quota_consumer::QuotaConsumerError> {
        self.usage_get_raw_on_open_route().await
    }
}

struct Insula {
    connector: Box<dyn InsulaConnector>,
    route: Option<Box<dyn InsulaRoute>>,
}

impl Insula {
    fn new(connection_file: PathBuf) -> Self {
        Self::with_connector(Box::new(DaemonInsulaConnector { connection_file }))
    }

    fn with_connector(connector: Box<dyn InsulaConnector>) -> Self {
        Self {
            connector,
            route: None,
        }
    }

    async fn ensure_route(&mut self) -> Result<(), crate::quota_consumer::QuotaConsumerError> {
        if self.route.is_none() {
            self.route = Some(self.connector.connect().await?);
        }
        Ok(())
    }

    fn invalidate_on_error(
        &mut self,
        result: &Result<Vec<u8>, crate::quota_consumer::QuotaConsumerError>,
    ) {
        if result
            .as_ref()
            .is_err_and(crate::quota_consumer::QuotaConsumer::should_reconnect)
        {
            // Let the next request reconnect instead of retrying this operation in place.
            self.route.take();
        }
    }
}

impl SampleSource for Insula {
    async fn fetch(&mut self, key: &str) -> Result<Vec<u8>, String> {
        self.ensure_route().await.map_err(|e| e.to_string())?;
        let result = self.route.as_mut().unwrap().fetch(key).await;
        self.invalidate_on_error(&result);
        result.map_err(|e| e.to_string())
    }

    async fn snapshot(&mut self) -> Result<Vec<u8>, QuotaConsumerError> {
        self.ensure_route().await?;
        let result = self.route.as_mut().unwrap().snapshot().await;
        self.invalidate_on_error(&result);
        result
    }
}

#[derive(Deserialize)]
struct EventEnvelope {
    result: EventResult,
}
#[derive(Deserialize)]
struct EventResult {
    body: Box<RawValue>,
    digest: String,
    event_key: String,
    event_name: String,
}
#[derive(Deserialize)]
struct SampleIdentity {
    provider: String,
    account: Option<String>,
    #[serde(rename = "personId")]
    person: Option<String>,
    epoch: String,
    seq: u64,
}

type AccountKey = (String, Option<String>, Option<String>);

impl SampleIdentity {
    fn account_key(&self) -> AccountKey {
        (
            self.provider.clone(),
            self.account.clone(),
            self.person.clone(),
        )
    }
}

#[derive(Default)]
struct SequenceState {
    epoch: Option<String>,
    retired: HashSet<String>,
    sequences: HashMap<AccountKey, u64>,
    /// Set when samples were acknowledged without their bodies; one `usage.get`
    /// snapshot then stands in for everything they carried.
    owe_snapshot: bool,
    last_catch_up_attempt: Option<Instant>,
    /// Subjects this consumer doesn't read, already logged once each.
    skipped_subjects: HashSet<String>,
}

/// Insula keeps only its newest samples per account and none from before its
/// own restart, so past this many pending events the backlog is acknowledged
/// unread and replaced by one snapshot instead of fetched event by event.
const CATCH_UP_LAG: u64 = 64;
/// Snapshot attempts while catching up, so a failing `usage.get` can't turn a
/// backlog into one route open per event.
const CATCH_UP_SNAPSHOT_EVERY: Duration = Duration::from_secs(30);

async fn catch_up_snapshot<S: SampleSource>(
    source: &mut S,
    live: &LiveQuota,
    state: &mut SequenceState,
    now: Instant,
) {
    if !state.catch_up_deadline(now).is_some_and(|due| due <= now) {
        return;
    }
    state.last_catch_up_attempt = Some(now);
    if snapshot(source, live).await {
        state.owe_snapshot = false;
    }
}

/// Insula answers a refused `events_get` with a normal reply body
/// `{"error":{"code":..}}` rather than an error frame.
fn insula_error_code(bytes: &[u8]) -> Option<String> {
    let value: Value = serde_json::from_slice(bytes).ok()?;
    value.get("result").is_none().then_some(())?;
    value
        .get("error")?
        .get("code")?
        .as_str()
        .map(str::to_string)
}

impl SequenceState {
    fn catch_up_deadline(&self, now: Instant) -> Option<Instant> {
        self.owe_snapshot.then(|| {
            self.last_catch_up_attempt
                .map_or(now, |at| at + CATCH_UP_SNAPSHOT_EVERY)
        })
    }

    fn stale(&self, sample: &SampleIdentity) -> bool {
        self.retired.contains(&sample.epoch)
            || (self.epoch.as_deref() == Some(&sample.epoch)
                && self
                    .sequences
                    .get(&sample.account_key())
                    .is_some_and(|seq| sample.seq <= *seq))
    }
    fn needs_snapshot(&self, sample: &SampleIdentity) -> bool {
        self.epoch.as_deref() != Some(&sample.epoch)
            || sample.seq
                > self
                    .sequences
                    .get(&sample.account_key())
                    .copied()
                    .unwrap_or(0)
                    .saturating_add(1)
    }
    fn commit(&mut self, sample: SampleIdentity) {
        if self.epoch.as_deref() != Some(&sample.epoch) {
            if let Some(old) = self.epoch.replace(sample.epoch) {
                self.retired.insert(old);
            }
            self.sequences.clear();
        }
        self.sequences
            .insert((sample.provider, sample.account, sample.person), sample.seq);
    }
}

fn verify(message: &Message, bytes: &[u8]) -> Result<(SampleIdentity, Value), String> {
    let envelope: EventEnvelope = serde_json::from_slice(bytes).map_err(|e| e.to_string())?;
    let result = envelope.result;
    if result.event_key != message.id
        || result.event_name != "quota_sampled"
        || result.digest != message.digest.to_string()
        || !quota_bus::content_digest_matches(result.body.get().as_bytes(), message.digest)
    {
        return Err("quota sample digest or event identity mismatch".into());
    }
    let identity: SampleIdentity =
        serde_json::from_str(result.body.get()).map_err(|e| e.to_string())?;
    let hints = &message.headers;
    if identity.epoch.is_empty()
        || identity.provider.is_empty()
        || identity.seq == 0
        || hints.get("kind").map(String::as_str) != Some("quota_sampled")
        || hints.get("provider") != Some(&identity.provider)
        || hints.get("account") != identity.account.as_ref()
        || hints.get("person") != identity.person.as_ref()
        || hints.get("epoch") != Some(&identity.epoch)
        || hints.get("seq") != Some(&identity.seq.to_string())
    {
        return Err("quota sample header/body mismatch".into());
    }
    let mut key = BTreeMap::from([
        ("provider", json!(identity.provider)),
        ("epoch", json!(identity.epoch)),
        ("seq", json!(identity.seq)),
    ]);
    if let Some(account) = &identity.account {
        key.insert("account", json!(account));
    }
    if let Some(person) = &identity.person {
        key.insert("person", json!(person));
    }
    // Identity keys have a canonical sorted order independent of JSON map features.
    let key =
        ContentDigest::of_bytes(&serde_json::to_vec(&key).map_err(|e| e.to_string())?).to_string();
    if key != message.id {
        return Err("quota sample event key mismatch".into());
    }
    let value = serde_json::from_str(result.body.get()).map_err(|e| e.to_string())?;
    Ok((identity, value))
}

#[derive(Debug)]
enum ConsumeError {
    Bus(String),
    Rejected(String),
}

async fn consume_one<C: StreamCursor, S: SampleSource>(
    cursor: &mut C,
    source: &mut S,
    live: &LiveQuota,
    state: &mut SequenceState,
    subject: &str,
) -> Result<(), ConsumeError> {
    let delivery = cursor
        .next()
        .await
        .map_err(|e| ConsumeError::Bus(e.to_string()))?;
    let Some(delivery) = delivery else {
        return Ok(());
    };
    striatum_store::job_timing::run("quota_feed", async {
        let message = delivery.message;
        if message.subject != subject {
            // Only Insula's quota samples are read here. Another subject in this
            // durable's filter will never become readable by redelivery, so it is
            // acknowledged and skipped; NAKing it would redeliver it forever and fill
            // the ack-pending window ahead of quota samples.
            if state.skipped_subjects.insert(message.subject.clone()) {
                eprintln!(
                    "[striatum] quota consumer skipped unread event subject {}",
                    message.subject
                );
            }
            return cursor
                .ack()
                .await
                .map_err(|e| ConsumeError::Bus(e.to_string()));
        }
        let far_behind = live
            .cache
            .lock()
            .ok()
            .and_then(|cache| cache.consumer.lag)
            .is_some_and(|lag| lag > CATCH_UP_LAG);
        let retired_epoch = message
            .headers
            .get("epoch")
            .is_some_and(|epoch| state.retired.contains(epoch));
        if retired_epoch {
            // The newer epoch's own snapshot already replaced this sample's reading.
            return cursor
                .ack()
                .await
                .map_err(|e| ConsumeError::Bus(e.to_string()));
        }
        if far_behind {
            state.owe_snapshot = true;
            catch_up_snapshot(source, live, state, Instant::now()).await;
            return cursor
                .ack()
                .await
                .map_err(|e| ConsumeError::Bus(e.to_string()));
        }
        catch_up_snapshot(source, live, state, Instant::now()).await;
        let mut permanent = false;
        let result = async {
            let bytes = match source.fetch(&message.id).await {
                Ok(bytes) => bytes,
                Err(error) if error.contains("event_not_found") => {
                    state.owe_snapshot = true;
                    catch_up_snapshot(source, live, state, Instant::now()).await;
                    return Ok(());
                }
                Err(error) => return Err(error),
            };
            // A refusal is final for this event: retrying returns the same answer,
            // so acknowledge it. An expired body is replaced by one snapshot.
            if let Some(code) = insula_error_code(&bytes) {
                if code == "event_not_found" {
                    state.owe_snapshot = true;
                    catch_up_snapshot(source, live, state, Instant::now()).await;
                } else {
                    eprintln!(
                        "[striatum] insula refused quota event {}: {code}",
                        message.id
                    );
                }
                return Ok(());
            }
            let (sample, body) = verify(&message, &bytes).map_err(|error| {
                permanent = true;
                error
            })?;
            if !state.stale(&sample) {
                let recovery = state.needs_snapshot(&sample);
                if recovery {
                    cursor.in_progress().await.map_err(|e| e.to_string())?;
                    // A snapshot read after this event includes at least its observation;
                    // applying the earlier body afterwards could roll that snapshot back.
                    let body = source.snapshot().await.map_err(|e| e.to_string())?;
                    live.store_body(body, false).await?;
                    state.owe_snapshot = false;
                }
                if let Some(body) = live.place_seat_reading(body)? {
                    if !live.covered_by_snapshot(&body, recovery)? {
                        live.store_body(live.sample_body(body)?, true).await?;
                    }
                }
                state.commit(sample);
            }
            Ok::<_, String>(())
        }
        .await;
        if let Err(error) = result {
            if permanent {
                tracing::warn!(id = message.id, error, "quota notice terminated");
                cursor
                    .term(Some("invalid_quota_notice"))
                    .await
                    .map_err(|e| ConsumeError::Bus(e.to_string()))?;
            } else {
                cursor
                    .nak(REDELIVERY_DELAY)
                    .await
                    .map_err(|e| ConsumeError::Bus(e.to_string()))?;
            }
            return Err(ConsumeError::Rejected(error));
        }
        cursor
            .ack()
            .await
            .map_err(|e| ConsumeError::Bus(e.to_string()))
    })
    .await
}

async fn snapshot<S: SampleSource>(source: &mut S, live: &LiveQuota) -> bool {
    striatum_store::job_timing::run("quota_snapshot_poll", async {
        let result = match source.snapshot().await {
            Ok(body) => live
                .store_body(body, false)
                .await
                .map_err(QuotaConsumerError::Message),
            Err(error) => Err(error),
        };
        if let Err(error) = result {
            if let Ok(mut guard) = live.cache.lock() {
                crate::record_quota_refresh_failure(&mut guard, "usage.get", &error);
                guard
                    .source
                    .observe_route_open(matches!(&error, QuotaConsumerError::ModuleAbsent(_)));
            }
            if let Ok(mut guard) = live.accounts.lock() {
                guard.last_insula_error = Some(error.to_string());
            }
            false
        } else {
            true
        }
    })
    .await
}

#[cfg(test)]
async fn poll_if_due<S: SampleSource>(
    source: &mut S,
    live: &LiveQuota,
    schedule: &mut SnapshotSchedule,
    now: Instant,
) {
    maintain_inventory(source, live, schedule, &mut SequenceState::default(), now).await;
}

async fn maintain_inventory<S: SampleSource>(
    source: &mut S,
    live: &LiveQuota,
    schedule: &mut SnapshotSchedule,
    sequence: &mut SequenceState,
    now: Instant,
) {
    if schedule.due(now) {
        // A successful full inventory also replaces the samples behind any quota
        // notices acknowledged before their bodies could be read.
        if sequence.owe_snapshot {
            sequence.last_catch_up_attempt = Some(now);
        }
        let success = snapshot(source, live).await;
        if success {
            sequence.owe_snapshot = false;
        }
        schedule.completed(now, success);
    } else {
        catch_up_snapshot(source, live, sequence, now).await;
    }
}

const SNAPSHOT_FLUSH_INTERVAL: Duration = Duration::from_secs(60);

/// Persist only a changed, live cache. The row's timestamp and JSON remain the
/// existing snapshot format; account readings are already durable at each ACK.
pub(super) async fn flush_snapshot(
    cache: SharedQuotaCache,
    store: SharedStore,
) -> Result<(), String> {
    let Some(snapshot) = snapshot_for_flush(&cache)? else {
        return Ok(());
    };
    write_pending_snapshot(snapshot, store).await
}

fn snapshot_for_flush(cache: &SharedQuotaCache) -> Result<Option<PendingSnapshot>, String> {
    let cache = cache.lock().map_err(|_| "quota cache poisoned")?;
    if cache.refreshed_at_ms == 0 || cache.restored_from_ms.is_some() {
        return Ok(None);
    }
    Ok(Some(PendingSnapshot {
        windows: cache.windows.clone(),
        observed_at_ms: cache.refreshed_at_ms,
        generation: cache.snapshot_persistence.publication_generation,
        written_generation: Arc::clone(&cache.snapshot_persistence.written_generation),
    }))
}

async fn write_pending_snapshot(
    snapshot: PendingSnapshot,
    store: SharedStore,
) -> Result<(), String> {
    crate::stage_timing::spawn_job_blocking(move || {
        // A timer's blocking job can outlive its task. Serialize only flushes,
        // skipping an old capture if a newer final flush has already succeeded.
        // Neither the cache lock nor any lock taken by request readers is held.
        let mut written = snapshot
            .written_generation
            .lock()
            .map_err(|_| "quota flush poisoned")?;
        if snapshot.generation <= *written {
            return Ok(());
        }
        crate::write_quota_snapshot(&store, &snapshot.windows, snapshot.observed_at_ms)?;
        *written = snapshot.generation;
        Ok(())
    })
    .await
    .map_err(|e| e.to_string())?
}

async fn flush_snapshot_loop(cache: SharedQuotaCache, store: SharedStore, interval: Duration) {
    let failures = RepeatedFailures::default();
    loop {
        // Sleep after each completed attempt: even a slow flush cannot make the
        // next attempt issue another snapshot commit less than a minute later.
        tokio::time::sleep(interval).await;
        match striatum_store::job_timing::run(
            "quota_snapshot_flush",
            flush_snapshot(Arc::clone(&cache), Arc::clone(&store)),
        )
        .await
        {
            Ok(()) => failures.worked("quota snapshot flush"),
            Err(error) if failures.is_new("quota snapshot flush", &error) => {
                tracing::warn!(error, "quota snapshot not persisted; will retry");
            }
            Err(_) => {}
        }
    }
}

pub(super) async fn finish_clean_exit(
    loops: crate::background::BackgroundLoops,
    cache: SharedQuotaCache,
    store: SharedStore,
) -> Result<(), String> {
    loops.shutdown().await;
    flush_snapshot(cache, store).await
}

pub(super) async fn run(
    connection_file: PathBuf,
    cache: SharedQuotaCache,
    accounts: account_quota::SharedAccountQuota,
    store: SharedStore,
    handler: crate::route_facts::Handler,
    bus_slot: crate::preferences_changed::BusSlot,
    wake: crate::preferences_changed::Wake,
) {
    let live = LiveQuota {
        cache,
        accounts,
        store,
        snapshot_baseline: Default::default(),
        supply: Arc::new(Mutex::new(crate::supply_changed::FirstReadings::new(wake))),
    };
    // Keep the flush timer polling even while delivery waits for a notice or a
    // usage.get reply. Neither side cancels an in-flight delivery at each tick.
    tokio::select! {
        _ = flush_snapshot_loop(Arc::clone(&live.cache), Arc::clone(&live.store), SNAPSHOT_FLUSH_INTERVAL) => {},
        _ = delivery_loop(connection_file, &live, handler, bus_slot) => {},
    }
}

async fn delivery_loop(
    connection_file: PathBuf,
    live: &LiveQuota,
    handler: crate::route_facts::Handler,
    bus_slot: crate::preferences_changed::BusSlot,
) {
    let mut source = Insula::new(connection_file.clone());
    let mut state = SequenceState::default();
    let mut bus = None::<quota_bus::AttachedBus>;
    // Keep the KV watch alive across event durable attach or settlement failures.
    let mut connection = None;
    let mut schedule = SnapshotSchedule::new(Instant::now());
    let mut reconnect = quota_bus::reconnect::Backoff::new(
        Instant::now(),
        crate::now_ms() ^ u64::from(std::process::id()),
    );
    let mut unbound_since = Some(Instant::now());
    let failures = RepeatedFailures::default();
    live.attached(false, Some("connecting to quota durable".into()));
    loop {
        if bus.is_none() {
            if let Some(result) = reconnect
                .attempt(
                    Instant::now(),
                    striatum_store::job_timing::run(
                        "quota_feed_attach",
                        quota_bus::attach(
                            &connection_file,
                            handler.clone(),
                            &mut connection,
                            &bus_slot,
                        ),
                    ),
                )
                .await
            {
                match result {
                    Ok(attached) => {
                        bus = Some(attached);
                        unbound_since = None;
                        failures.worked("quota event reader");
                    }
                    Err(error) => {
                        quota_bus::unbound(&handler, &error);
                    }
                }
            }
        }
        schedule.observe_binding(&live.cache, &mut reconnect, Instant::now());
        maintain_inventory(&mut source, live, &mut schedule, &mut state, Instant::now()).await;
        let Some(attached) = bus.as_mut() else {
            let error = live
                .cache
                .lock()
                .ok()
                .and_then(|cache| cache.consumer.last_error.clone());
            if unbound_since.is_some_and(|since| since.elapsed() > Duration::from_secs(60))
                && !error.as_deref().is_some_and(quota_bus::no_durable)
                && failures.is_new(
                    "quota event reader",
                    &error.as_deref().unwrap_or("no reason known"),
                )
            {
                tracing::warn!(error, "event reader unbound for more than 60 seconds");
            }
            let wake = reconnect.deadline().min(schedule.next);
            let wake = state
                .catch_up_deadline(Instant::now())
                .map_or(wake, |due| wake.min(due));
            tokio::time::sleep_until(wake.into()).await;
            continue;
        };
        let mut down = None;
        let received = tokio::select! {
            result = attached.deliveries.recv() => result,
            _ = tokio::time::sleep(Duration::from_secs(1)) => { continue; }
        };
        if let Some(Ok(event)) = received {
            let payload = quota_bus::payload(&attached.names, &event);
            let payload = match payload {
                Ok(payload) => payload,
                Err(error) => {
                    tracing::warn!(error, id = event.msg_id, "malformed event terminated");
                    if let Err(error) = event.term().await {
                        down = Some(error.to_string());
                    } else {
                        handler.refused_publisher(
                            &event.subject.module,
                            &event.subject.event,
                            event.subject.version,
                        );
                    }
                    if down.is_none() {
                        continue;
                    }
                    // A settlement failure must reconnect rather than silently losing a notice.
                    bus = None;
                    quota_bus::unbound(
                        &handler,
                        down.as_deref().unwrap_or("event settlement failed"),
                    );
                    reconnect.failed(Instant::now());
                    unbound_since.get_or_insert_with(Instant::now);
                    continue;
                }
            };
            let mut cursor = quota_bus::Cursor {
                event: &event,
                acknowledged: false,
                notice: Some(cortexkit_bus_trait::StreamDelivery {
                    stream_seq: event.stream_sequence,
                    delivery_count: payload.delivery_count,
                    message: payload.message.clone(),
                }),
            };
            let handled = handler
                .consume(&mut cursor, &attached.names, &payload)
                .await;
            if handled == Ok(true) {
                if cursor.acknowledged {
                    reconnect.healthy();
                }
                continue;
            }
            if let Err(error) = handled {
                down = Some(error);
            } else if payload.body.len() > 4096 || payload.message.subject != attached.subject {
                tracing::warn!(
                    subject = payload.message.subject,
                    "unknown event terminated"
                );
                if let Err(error) = event.term().await {
                    down = Some(error.to_string());
                }
            } else {
                let before_generation = live
                    .cache
                    .lock()
                    .ok()
                    .map(|cache| cache.snapshot_persistence.publication_generation);
                match consume_one(
                    &mut cursor,
                    &mut source,
                    &live,
                    &mut state,
                    &attached.subject,
                )
                .await
                {
                    Ok(()) => {
                        reset_after_quota_ack(
                            &live,
                            before_generation,
                            cursor.acknowledged,
                            &mut reconnect,
                        );
                    }
                    Err(ConsumeError::Rejected(error)) => {
                        tracing::warn!(error, "quota event refused")
                    }
                    Err(ConsumeError::Bus(error)) => down = Some(error),
                }
            }
        } else {
            down = Some(
                received
                    .and_then(Result::err)
                    .unwrap_or_else(|| "event reader stopped".into()),
            );
        }
        if let Some(error) = down {
            bus = None;
            quota_bus::unbound(&handler, &error);
            unbound_since.get_or_insert_with(Instant::now);
            reconnect.failed(Instant::now());
        }
    }
}

fn reset_after_quota_ack(
    live: &LiveQuota,
    before_generation: Option<u64>,
    acknowledged: bool,
    reconnect: &mut quota_bus::reconnect::Backoff,
) {
    // Expired quota notices can be ACKed while snapshot recovery is still owed.
    // Only a published reading/snapshot plus its ACK proves application progress.
    let after_generation = live
        .cache
        .lock()
        .ok()
        .map(|cache| cache.snapshot_persistence.publication_generation);
    if acknowledged
        && before_generation
            .zip(after_generation)
            .is_some_and(|(before, after)| after > before)
    {
        reconnect.healthy();
    }
}

pub(crate) fn observe_binding(
    cache: &SharedQuotaCache,
    reconnect: &mut quota_bus::reconnect::Backoff,
    now: Instant,
) -> bool {
    let bound_since = cache.lock().ok().and_then(|mut cache| {
        if cache
            .consumer
            .route_facts
            .reader_bound(cache.consumer.attached)
        {
            Some(*cache.consumer.route_facts.bound_since.get_or_insert(now))
        } else {
            cache.consumer.route_facts.bound_since = None;
            None
        }
    });
    reconnect.observe_bound(now, bound_since);
    bound_since.is_some()
}

#[cfg(test)]
#[path = "quota_events_tests.rs"]
mod tests;
#[cfg(test)]
pub(crate) use tests::admission_roster_tests as admission_test_ingest;

// The request CPU bench depends on this adapter to measure the real ingestion path.
#[cfg(test)]
pub(crate) mod bench {
    use super::*;
    use cortexkit_bus_inmemory::{InMemoryBus, InMemoryConfig, InMemoryStreamCursor};
    use cortexkit_bus_trait::{DurableOwner, Headers, Stream};

    struct Source {
        replies: HashMap<String, Vec<u8>>,
        snapshots: usize,
    }
    impl SampleSource for Source {
        async fn fetch(&mut self, key: &str) -> Result<Vec<u8>, String> {
            self.replies
                .get(key)
                .cloned()
                .ok_or_else(|| "event_not_found".into())
        }
        async fn snapshot(&mut self) -> Result<Vec<u8>, QuotaConsumerError> {
            self.snapshots += 1;
            // With no matching reading in the snapshot, ingestion applies
            // both the full reply and the epoch-start event's body.
            Ok(br#"{"result":[]}"#.to_vec())
        }
    }

    pub(crate) struct QuotaBurst {
        live: LiveQuota,
        source: Source,
        cursor: InMemoryStreamCursor,
        sequence: SequenceState,
        events: usize,
    }
    impl QuotaBurst {
        pub(crate) async fn new(store: SharedStore, events: usize) -> Self {
            let owner = DurableOwner::Module("striatum");
            let bus = InMemoryBus::new(InMemoryConfig::default().with_durable(owner));
            let mut source = Source {
                replies: HashMap::new(),
                snapshots: 0,
            };
            for seq in 1..=events {
                let body = json!({"provider":"codex","account":"cpu-burst","apiProvider":"cpu-provider-0",
                    "fetchedAt": crate::account_selection::rfc3339(crate::now_ms() as i64 + seq as i64 * 1_000),
                    "usage":{"primary":{"usedPercent":seq % 90,"windowMinutes":300}},
                    "epoch":"cpu-epoch","seq":seq});
                let key = ContentDigest::of_bytes(
                    &serde_json::to_vec(&BTreeMap::from([
                        ("provider", json!("codex")),
                        ("account", json!("cpu-burst")),
                        ("epoch", json!("cpu-epoch")),
                        ("seq", json!(seq)),
                    ]))
                    .unwrap(),
                )
                .to_string();
                let digest = ContentDigest::of_bytes(&serde_json::to_vec(&body).unwrap());
                let headers = Headers::from([
                    ("kind".into(), "quota_sampled".into()),
                    ("provider".into(), "codex".into()),
                    ("account".into(), "cpu-burst".into()),
                    ("epoch".into(), "cpu-epoch".into()),
                    ("seq".into(), seq.to_string()),
                ]);
                let _ = bus
                    .publish("cpu.quota", &key, digest, headers)
                    .await
                    .unwrap();
                source.replies.insert(
                    key.clone(),
                    serde_json::to_vec(&json!({"result":{
                    "event_name":"quota_sampled","event_key":key,"digest":digest.to_string(),
                    "body":body,"published_at":1}}))
                    .unwrap(),
                );
            }
            Self {
                live: LiveQuota {
                    cache: Default::default(),
                    accounts: Default::default(),
                    store,
                    snapshot_baseline: Default::default(),
                    supply: Default::default(),
                },
                source,
                cursor: bus.consumer(owner).await.unwrap(),
                sequence: Default::default(),
                events: 0,
            }
        }
        pub(crate) async fn next(&mut self) {
            consume_one(
                &mut self.cursor,
                &mut self.source,
                &self.live,
                &mut self.sequence,
                "cpu.quota",
            )
            .await
            .unwrap();
            self.events += 1;
        }
        pub(crate) fn applied_bodies(&self) -> usize {
            self.events + self.source.snapshots
        }
    }
}
