use std::collections::BTreeMap;
#[cfg(test)]
use std::path::Path;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use cortexkit_claustrum_client::{CredentialResolver, ScopedCredentialListing};
use serde_json::Value;
use subc_client_rs::{CallOptions, ConsumerOptions, SubcConsumer};

use crate::account_selection::RequestDecision;
use crate::broca_credentials::BrocaCredentials;

use super::super::{accounts, Caller, Deps};
use super::DescribeCache;

type DescribeFlight = tokio::sync::Mutex<Option<tokio::time::Instant>>;

#[derive(Debug, Clone, Default)]
pub(crate) struct AdmissionDescribes(Arc<Mutex<BTreeMap<String, Arc<DescribeFlight>>>>);

impl AdmissionDescribes {
    fn flight(&self, module: &str) -> Option<Arc<DescribeFlight>> {
        let mut flights = self.0.lock().ok()?;
        let now = tokio::time::Instant::now();
        flights.retain(|_, flight| {
            Arc::strong_count(flight) > 1
                || flight
                    .try_lock()
                    .is_ok_and(|retry| retry.is_some_and(|at| at > now))
        });
        Some(flights.entry(module.to_owned()).or_default().clone())
    }
}

const DESCRIBE_RETRY_DELAY: Duration = Duration::from_secs(5);

pub(crate) fn tier_view_unknown(credentials: &BrocaCredentials, module: &str, now: i64) -> bool {
    match credentials.runner_describe_observed.get(module) {
        Some(at) => now.saturating_sub(*at) >= super::describe_cache::LAST_GOOD_MS,
        None => !credentials.runner_service_tiers.contains_key(module),
    }
}

#[cfg(test)]
pub(crate) async fn fetch_describe(
    consumer: &SubcConsumer,
    _connection_file: &Path,
    module: &str,
    settings: &[crate::config_policy::RunnerPolicy],
    credentials: &crate::SharedBrocaCredentials,
) -> Option<Value> {
    fetch_describe_result(consumer, module, settings, credentials)
        .await
        .ok()
        .flatten()
        .map(|describe| describe.value)
}

pub(super) struct RunnerDescribe {
    pub(super) value: Value,
    pub(super) attested: Option<super::enrollment::Identity>,
    pub(super) expected: Option<super::enrollment::Identity>,
}

impl RunnerDescribe {
    pub(super) fn observe_attested(
        &self,
        module: &str,
        credentials: &mut BrocaCredentials,
        now: i64,
    ) {
        if let Some(identity) = &self.attested {
            super::decision_accounts::observe(credentials, module, identity, &self.value, now);
        }
    }
}

pub(super) async fn fetch_describe_result(
    consumer: &SubcConsumer,
    module: &str,
    settings: &[crate::config_policy::RunnerPolicy],
    credentials: &crate::SharedBrocaCredentials,
) -> Result<Option<RunnerDescribe>, super::enrollment::DescribeError> {
    let expected = credentials
        .lock()
        .ok()
        .and_then(|credentials| credentials.runner_describe_identities.get(module).cloned());
    super::enrollment::describe_with_identity(
        consumer,
        module,
        subc_protocol::BindIdentity::new(crate::DEFAULT_MODULE_ID, "runner-service-tiers"),
        br#"{"method":"role.describe","params":{"serves":true}}"#.to_vec(),
        CallOptions {
            timeout: Duration::from_secs(1),
            ..Default::default()
        },
        settings,
        credentials,
    )
    .await
    .map(|reply| {
        serde_json::from_slice(&reply.bytes)
            .ok()
            .map(|value| RunnerDescribe {
                value,
                attested: reply.attested,
                expected,
            })
    })
}

/// Poll unknown tier views before admission. A cold cache cannot establish
/// either that a bound tier is unavailable or that a fresh request must step down.
pub(crate) async fn refresh_admission_tiers(
    request: &Value,
    caller: &Caller,
    deps: &Deps<'_>,
    decision: &RequestDecision,
) {
    if request["method"] != "route.account_for" || request["params"]["mode"] == "continue" {
        return;
    }
    let params = &request["params"];
    let tier = decision
        .if_read()
        .and_then(|decision| decision.facts().service_tier.as_ref())
        .map(|bound| bound.tier.as_str())
        .or_else(|| params["service_tier"].as_str());
    if !tier.is_some_and(|tier| tier != "standard") {
        return;
    }
    let Some(module) = accounts::admission_runner(caller, deps) else {
        return;
    };
    refresh_account_inputs(deps.broca_credentials).await;
    let module = module.as_str();
    refresh_admission_describe(module, deps.broca_credentials, |path| async move {
        let consumer = SubcConsumer::connect(&path, ConsumerOptions::default())
            .await
            .ok()?;
        fetch_describe_result(
            &consumer,
            module,
            &super::super::operator_config(deps).v1_runners(),
            deps.broca_credentials,
        )
        .await
        .ok()
        .flatten()
    })
    .await;
}

async fn refresh_admission_describe<F>(
    module: &str,
    credentials: &crate::SharedBrocaCredentials,
    describe: impl FnOnce(std::path::PathBuf) -> F,
) where
    F: std::future::Future<Output = Option<RunnerDescribe>>,
{
    let Some(flights) = credentials
        .lock()
        .ok()
        .map(|credentials| credentials.admission_describes.clone())
    else {
        return;
    };
    let Some(flight) = flights.flight(module) else {
        return;
    };
    // Join the in-flight refresh rather than admitting against an unknown view
    // while another request may be about to publish a successful describe.
    let mut retry_at = flight.lock().await;
    if retry_at.is_some_and(|at| at > tokio::time::Instant::now()) {
        return;
    }
    let path = credentials.lock().ok().and_then(|credentials| {
        tier_view_unknown(&credentials, module, crate::now_ms() as i64)
            .then(|| credentials.connection_file_path.clone())
            .flatten()
    });
    let Some(path) = path else {
        return;
    };
    // Bound the connection, route open and describe together. No credentials
    // lock is held while the runner or daemon is unavailable.
    let describe = tokio::time::timeout(Duration::from_secs(2), describe(path))
        .await
        .ok()
        .flatten();
    if let Ok(mut credentials) = credentials.lock() {
        let now = crate::now_ms() as i64;
        let accepted = DescribeCache::default().reply(
            module,
            describe.as_ref().map(|describe| &describe.value),
            &mut credentials,
            now,
        );
        if let Some(describe) = describe {
            describe.observe_attested(module, &mut credentials, now);
        }
        *retry_at = (!accepted).then(|| tokio::time::Instant::now() + DESCRIBE_RETRY_DELAY);
    }
}

#[cfg(test)]
#[tokio::test(start_paused = true)]
async fn a_failed_request_describe_is_shared_and_retried_after_backoff() {
    use std::cell::Cell;

    let credentials = Arc::new(Mutex::new(BrocaCredentials::default()));
    credentials.lock().unwrap().connection_file_path = Some("unused-with-injected-describe".into());
    let calls = Cell::new(0);
    let fail = |_| async {
        calls.set(calls.get() + 1);
        tokio::time::sleep(Duration::from_secs(1)).await;
        None
    };
    tokio::join!(
        refresh_admission_describe("runner", &credentials, fail),
        refresh_admission_describe("runner", &credentials, fail),
    );
    refresh_admission_describe("runner", &credentials, fail).await;
    assert_eq!(
        calls.get(),
        1,
        "one dial for the two concurrent requests and immediate retry"
    );
    refresh_admission_describe("other-runner", &credentials, fail).await;
    assert_eq!(
        calls.get(),
        2,
        "one runner's failure must not delay another"
    );
    tokio::time::advance(Duration::from_secs(5)).await;
    refresh_admission_describe("runner", &credentials, fail).await;
    assert_eq!(calls.get(), 3, "retry after the negative result expires");
}

async fn refresh_account_inputs(credentials: &crate::SharedBrocaCredentials) {
    let Some((gate, path)) = credentials.lock().ok().and_then(|credentials| {
        crate::service_tiers::unobserved_account_input(&credentials)?;
        Some((
            credentials.admission_inputs.clone(),
            credentials.connection_file_path.clone()?,
        ))
    }) else {
        return;
    };
    if let Ok(guard) = gate.clone().try_lock_owned() {
        let credentials = credentials.clone();
        // The task owns the fetch so a waiting admission's deadline cannot
        // cancel the load shared with another admission.
        tokio::spawn(async move {
            let _guard = guard;
            let _ = tokio::time::timeout(Duration::from_secs(2), async {
                let listing = refresh_cold_listing(&credentials, async {
                    crate::vault::VaultResolver::new(path.clone(), "striatum")
                        .list_scoped()
                        .await
                        .ok()
                });
                let plans = async {
                    let needed = credentials.lock().is_ok_and(|credentials| {
                        credentials.plan_prices["prices"].as_array().is_none()
                    });
                    if needed {
                        if let Some(prices) =
                            crate::subscription_economics::fetch_plan_prices(&path, &credentials)
                                .await
                        {
                            crate::catalog_trust::publish_plan_prices(&credentials, &prices).await;
                        }
                    }
                };
                tokio::join!(
                    listing,
                    plans,
                    crate::broca_credentials::wait_for_billing_catalog(
                        &credentials,
                        Duration::from_secs(2),
                    )
                );
            })
            .await;
        });
    }
    let _ = tokio::time::timeout(Duration::from_secs(2), gate.lock()).await;
}

async fn refresh_cold_listing(
    credentials: &crate::SharedBrocaCredentials,
    list: impl std::future::Future<Output = Option<ScopedCredentialListing>>,
) {
    let needed = credentials
        .lock()
        .is_ok_and(|cache| cache.listing_version().is_none());
    if needed {
        if let Some(listing) = list.await {
            if let Ok(mut cache) = credentials.lock() {
                // The regular vault watch may have published while the cold read was in flight.
                if cache.listing_version().is_none() {
                    cache.apply_listing(&listing, crate::now_ms());
                }
            }
        }
    }
}

#[tokio::test]
async fn delayed_cold_admission_listing_cannot_overwrite_watched_view() {
    let credentials = crate::SharedBrocaCredentials::default();
    let (started, in_flight) = tokio::sync::oneshot::channel();
    let (release, delayed) = tokio::sync::oneshot::channel();
    let listing = |view: &str| ScopedCredentialListing {
        view: view.into(),
        ..Default::default()
    };
    tokio::join!(
        refresh_cold_listing(&credentials, async {
            started.send(()).unwrap();
            delayed.await.unwrap();
            Some(listing("active-key-view"))
        }),
        async {
            in_flight.await.unwrap();
            credentials
                .lock()
                .unwrap()
                .apply_listing(&listing("needs-reauth-view"), crate::now_ms());
            release.send(()).unwrap();
        }
    );
    assert_eq!(
        credentials
            .lock()
            .unwrap()
            .listing_version()
            .map(|(view, _)| view),
        Some("needs-reauth-view")
    );
}
