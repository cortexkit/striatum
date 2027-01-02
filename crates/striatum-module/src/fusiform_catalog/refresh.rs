use std::{
    collections::{BTreeSet, HashSet},
    sync::Arc,
    time::Duration,
};

use striatum_store::FusiformCatalogCursor;
use tokio::time::Instant;

use super::{error, CatalogSnapshot, FusiformCatalogError};
use crate::{BrocaCredentials, SharedBrocaCredentials};

/// Provider coverage of the published snapshot. Keep the provider index here
/// so checking a same-version poll does not scan all the catalog's models.
#[derive(Debug, Default)]
pub(crate) struct ImportCoverage {
    pub(super) catalog_providers: BTreeSet<String>,
    pub(super) applied_providers: HashSet<String>,
}

impl ImportCoverage {
    pub(crate) fn names_provider(&self, provider: &str) -> bool {
        self.catalog_providers.contains(provider)
    }

    /// Whether the loaded list has models of `provider`, or of the provider
    /// whose models it borrows, that the store doesn't have yet. The list is
    /// often there before the logins that say which providers to import.
    pub(crate) fn awaits(&self, credentials: &BrocaCredentials, provider: &str) -> bool {
        let waiting = |name: &str| !self.applied_providers.contains(name);
        let wanted = providers_to_import(credentials, &self.catalog_providers);
        wanted.contains(provider) && waiting(provider)
            || credentials
                .catalog_resolution_for_providers(&self.catalog_providers)
                .targets
                .get(provider)
                .is_some_and(|target| wanted.contains(target) && waiting(target))
    }

    /// The same for any provider that a login or runner has made usable.
    pub(crate) fn awaits_any(&self, credentials: &BrocaCredentials) -> bool {
        !providers_to_import(credentials, &self.catalog_providers)
            .is_subset(&self.applied_providers)
    }
}

pub(super) fn providers_to_import(
    credentials: &BrocaCredentials,
    catalog_providers: &BTreeSet<String>,
) -> HashSet<String> {
    let mut providers = credentials.mapped_providers();
    // A fresh store has no rows for an alias to borrow. Resolve against
    // the incoming catalog so the store can discover the target first.
    providers.extend(
        credentials
            .catalog_resolution_for_providers(catalog_providers)
            .targets
            .into_values(),
    );
    let now = crate::now_ms() as i64;
    providers.extend(
        credentials
            .runner_serves
            .iter()
            .filter(|(module, _)| credentials.runner_declarations.contains_key(*module))
            .flat_map(|(_, serves)| serves.keyless_providers(now))
            .filter(|provider| catalog_providers.contains(*provider))
            .map(str::to_owned),
    );
    providers.retain(|provider| catalog_providers.contains(provider));
    providers
}

pub(super) fn snapshot_with_new_providers(
    credentials: Option<&SharedBrocaCredentials>,
    version: i64,
) -> Result<Option<Arc<CatalogSnapshot>>, FusiformCatalogError> {
    let Some(credentials) = credentials else {
        return Ok(None);
    };
    let guard = credentials
        .lock()
        .map_err(|_| error("credential cache poisoned"))?;
    let Some(snapshot) = guard
        .catalog_snapshot
        .as_ref()
        .filter(|s| s.version() == version)
    else {
        return Ok(None);
    };
    // Removing access neither deletes catalog rows nor requires a replay.
    Ok(guard
        .catalog_import_coverage
        .awaits_any(&guard)
        .then(|| Arc::clone(snapshot)))
}

pub(super) fn needs_catalog_get(
    credentials: Option<&SharedBrocaCredentials>,
    cursor: Option<FusiformCatalogCursor>,
    version: i64,
    trust: Option<&crate::catalog_trust::Trust>,
) -> Result<bool, FusiformCatalogError> {
    let stored = crate::catalog_trust::Loaded(
        cursor
            .iter()
            .map(|cursor| cursor.trust_id.clone())
            .collect(),
    );
    // A catalog can be replaced without its version moving.
    if crate::catalog_trust::status_differs(trust, &stored) {
        return Ok(true);
    }
    let published_differs = match credentials {
        Some(cache) => {
            let guard = cache
                .lock()
                .map_err(|_| error("credential cache poisoned"))?;
            crate::catalog_trust::status_differs(trust, &guard.loaded_trust())
                || guard
                    .catalog_snapshot
                    .as_ref()
                    .is_some_and(|snapshot| snapshot.version() != version)
        }
        None => false,
    };
    // The facts transaction advances the cursor before operator grades are
    // committed and the catalog used by request handlers is published.
    Ok(published_differs || cursor.is_none_or(|cursor| cursor.catalog_version != version))
}

pub(super) fn poll_delay(credentials: &SharedBrocaCredentials, cadence: Duration) -> Duration {
    let retry = credentials.lock().ok().and_then(|guard| {
        guard
            .billing_catalog
            .retry_at
            .values()
            .copied()
            .chain(
                guard
                    .catalog_snapshot
                    .as_ref()
                    .and_then(|snapshot| snapshot.local_grades.retry_at),
            )
            .min()
    });
    retry.map_or(cadence, |due| {
        cadence.min(due.saturating_duration_since(Instant::now()))
    })
}
