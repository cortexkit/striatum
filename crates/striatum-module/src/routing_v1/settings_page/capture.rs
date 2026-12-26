//! The one saved page that can supply the baseline of a later comparison.

use super::*;
use crate::account_selection::Sweep;
use crate::broca_credentials::{BrocaCredentials, SharedBrocaCredentials};
use crate::catalog_trust::{page_catalog_with, Finding};
use crate::routing_v1::consumers;
use std::sync::Mutex;
use std::time::Duration;
use striatum_core::ModelFact;
use striatum_store::CatalogFactsSnapshot;
use tokio::time::Instant;

const MAX_AGE: Duration = Duration::from_secs(30);
static KEPT: Mutex<Option<Kept>> = Mutex::new(None);

struct Kept {
    inputs: Arc<Capture>,
    answers: Arc<comparison::Answers>,
    expiration: tokio::task::JoinHandle<()>,
    deadline: Instant,
}

pub(super) struct Current {
    pub catalog: PageCatalog,
    facts: Arc<CatalogFactsSnapshot>,
    credentials: BrocaCredentials,
    consumers: consumers::Catalog,
}

impl Current {
    pub fn read(finding: &Finding, deps: &Deps<'_>) -> Result<Self, Refusal> {
        let (catalog, credentials) =
            page_catalog_with(deps.broca_credentials, finding, BrocaCredentials::snapshot);
        if credentials.listing_version().is_none() {
            let mut refusal = provider_refusal(
                "routing_not_ready",
                "Routing is still loading the vault's list of logins, so it can't show the settings page yet. Try again in a second.",
            );
            refusal.detail.insert("retryable".into(), json!(true));
            refusal.detail.insert("retry_after_ms".into(), json!(1000));
            return Err(refusal);
        }
        Ok(Self {
            catalog,
            credentials,
            facts: deps.store.get_selection_catalog().map_err(store_refusal)?,
            consumers: consumers::declarations(),
        })
    }

    pub fn kept(&self, saved: &Draft) -> Option<(Arc<Capture>, Arc<comparison::Answers>)> {
        let kept = KEPT.lock().unwrap();
        let kept = kept.as_ref()?;
        let previous = &kept.inputs;
        (Instant::now() <= kept.deadline
            && previous.base == *saved.base()
            && Arc::ptr_eq(&previous.config, saved.config())
            && previous.catalog == self.catalog
            && previous.facts.generation == self.facts.generation
            && previous.listing.as_deref() == self.credentials.listing_version().map(|(id, _)| id)
            && previous.same_selection_catalog(&self.credentials)
            && previous.consumers.same_tasks(&self.consumers))
        .then(|| (previous.clone(), kept.answers.clone()))
    }

    pub fn capture(self, saved: &Draft, deps: &Deps<'_>) -> Result<Arc<Capture>, Refusal> {
        let started = Instant::now();
        let now = super::super::now_ms();
        let profiles = crate::task_profile_refresh::cache().snapshot();
        let listing = self
            .credentials
            .listing_version()
            .map(|(id, _)| id.to_owned());
        let accounts = Sweep::capture(deps.store).map_err(store_refusal)?;
        let quota = crate::ACCOUNT_QUOTA
            .get()
            .and_then(|state| state.lock().ok())
            .map(|state| state.clone())
            .unwrap_or_default();
        let accounts =
            accounts.sharing_answers_at(now as i64, Arc::new(quota), deps.broca_credentials);
        let quota_cache = deps.quota_cache.lock().map_err(store_refusal)?.clone();
        let observed = deps
            .store
            .observed_catalog_facts(&self.facts, now as f64)
            .map_err(store_refusal)?;
        let jobs = jobs::read_at(deps, now).map(Arc::new);
        Ok(Arc::new(Capture {
            started,
            now,
            base: saved.base().clone(),
            config: saved.config().clone(),
            catalog: self.catalog,
            consumers: self.consumers,
            listing,
            credentials: Arc::new(Mutex::new(self.credentials)),
            facts: self.facts,
            observed,
            profiles,
            jobs,
            accounts,
            quota_cache: Arc::new(Mutex::new(quota_cache)),
        }))
    }
}

pub(super) struct Capture {
    started: Instant,
    pub now: u64,
    base: Base,
    config: Arc<crate::config_overrides::LiveConfig>,
    pub catalog: PageCatalog,
    consumers: consumers::Catalog,
    listing: Option<String>,
    credentials: SharedBrocaCredentials,
    facts: Arc<CatalogFactsSnapshot>,
    observed: Vec<ModelFact>,
    profiles: Arc<crate::task_profile_refresh::ProfileSnapshot>,
    pub jobs: Option<Arc<jobs::Jobs>>,
    accounts: Sweep,
    quota_cache: crate::SharedQuotaCache,
}

impl Capture {
    fn same_selection_catalog(&self, current: &BrocaCredentials) -> bool {
        let captured = self.credentials.lock().unwrap();
        captured.same_snapshot(current)
            || (captured.billing_catalog == current.billing_catalog
                && captured.plan_prices == current.plan_prices
                && captured.runner_declarations == current.runner_declarations)
    }

    /// `deps` with the captured quota readings and logins in place of the live
    /// ones.
    pub fn deps(&self, deps: &OwnedDeps) -> OwnedDeps {
        OwnedDeps {
            quota_cache: self.quota_cache.clone(),
            broca_credentials: self.credentials.clone(),
            ..deps.clone()
        }
    }

    pub fn accounts(&self) -> Sweep {
        self.accounts.fork_with_fresh_answers()
    }

    pub fn shown(
        &self,
        draft: &Draft,
        accounts: &Sweep,
        deps: &Deps<'_>,
    ) -> Result<Shown, Refusal> {
        let config = draft.config().clone();
        let registry = Arc::new(self.consumers.effective(&config));
        let inputs = select::RequestInputs::for_page(
            deps,
            config,
            registry,
            self.facts.clone(),
            self.observed.clone(),
        );
        Shown::new(
            accounts,
            inputs,
            self.profiles.clone(),
            deps,
            self.catalog.state,
        )
    }

    pub fn keep(self: &Arc<Self>, answers: comparison::Answers) {
        let mut kept = KEPT.lock().unwrap();
        discard(&mut kept);
        let deadline = self.started + MAX_AGE;
        if Instant::now() >= deadline {
            return;
        }
        let capture = Arc::downgrade(self);
        let expiration = tokio::spawn(async move {
            tokio::time::sleep_until(deadline).await;
            let mut kept = KEPT.lock().unwrap();
            if kept
                .as_ref()
                .is_some_and(|kept| capture.as_ptr() == Arc::as_ptr(&kept.inputs))
            {
                kept.take();
            }
        });
        *kept = Some(Kept {
            inputs: self.clone(),
            answers: Arc::new(answers),
            expiration,
            deadline,
        });
    }
}

fn discard(kept: &mut Option<Kept>) {
    if let Some(old) = kept.take() {
        old.expiration.abort();
    }
}

#[cfg(test)]
pub(super) fn clear() {
    discard(&mut KEPT.lock().unwrap());
}

#[cfg(test)]
pub(super) fn age_past_deadline() {
    KEPT.lock().unwrap().as_mut().unwrap().deadline = Instant::now() - Duration::from_millis(1);
}
