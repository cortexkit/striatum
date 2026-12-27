//! The catalog as account requests read it, prepared once for all of them.
//!
//! Every account request, report and selection asks which rows the catalog
//! holds, which providers borrow another provider's rows, and which sign-ins may
//! serve them. The answers follow from the stored catalog and the vault's list
//! of logins alone. Both change a few times an hour, while requests come many
//! times a minute, so the requests between two changes share one copy.

use std::sync::{Arc, Mutex, PoisonError};

use cortexkit_claustrum_client::ListedCredential;
use striatum_core::ModelFact;
use striatum_store::{CatalogFactsSnapshot, CatalogFingerprintKey};

use super::fact_index::{FactIndex, SpellingIndex};
use super::*;
use crate::broca_credentials::{AuthCatalog, BrocaCredentials};
use crate::shared::Shared;

/// Never changed once it's built. Only tests can copy it, to try other rows.
#[cfg_attr(test, derive(Clone))]
pub(crate) struct AccountCatalog {
    generation: CatalogFingerprintKey,
    /// Held so that its address can't be given to another list.
    listing: Shared<Vec<ListedCredential>>,
    /// The present rows of the catalog, then the rows that providers without
    /// any of their own borrow.
    pub(super) facts: Vec<ModelFact>,
    by_model: FactIndex,
    pub(super) spellings: SpellingIndex,
    /// The catalog's providers, without those that borrow, and the sign-ins
    /// that each provider documents.
    pub(super) auth: AuthCatalog,
    /// Each provider that borrows rows, with the one it borrows them from.
    pub(super) targets: BTreeMap<String, String>,
}

/// The catalog of the last change. An older one lives as long as its requests.
static NEWEST: Mutex<Option<Arc<AccountCatalog>>> = Mutex::new(None);

impl AccountCatalog {
    /// The catalog of `snapshot` for the logins that `credentials` lists.
    pub(super) fn prepared(
        snapshot: &CatalogFactsSnapshot,
        credentials: &BrocaCredentials,
    ) -> Arc<Self> {
        // Built under the lock: requests that arrive together after a change
        // wait for one copy instead of each making their own.
        let mut newest = NEWEST.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some(catalog) = newest.as_ref().filter(|catalog| {
            catalog.generation == snapshot.generation
                && catalog.listing.is_same(credentials.listing())
        }) {
            return Arc::clone(catalog);
        }
        let catalog = Arc::new(Self::build(snapshot, credentials));
        *newest = Some(Arc::clone(&catalog));
        catalog
    }

    fn build(snapshot: &CatalogFactsSnapshot, credentials: &BrocaCredentials) -> Self {
        #[cfg(test)]
        CATALOG_BUILDS.fetch_add(1, Ordering::Relaxed);
        let targets = credentials.catalog_targets(&snapshot.facts);
        let mut auth: AuthCatalog = snapshot.facts.iter().collect();
        auth.providers.clone_from(&snapshot.providers);
        auth.inherit_aliases(&targets);
        let mut facts = snapshot.facts.clone();
        striatum_core::score_alias::append_alias_rows(&mut facts, &targets);
        Self {
            generation: snapshot.generation,
            listing: credentials.listing().clone(),
            by_model: fact_index::index(&facts),
            spellings: SpellingIndex::of(&facts),
            facts,
            auth,
            targets,
        }
    }

    /// The first row for this provider and model, as
    /// `facts.iter().find(..)` would return it.
    pub(super) fn fact(&self, provider: &str, model: &str) -> Option<&ModelFact> {
        let position = self.by_model.get(provider)?.get(model)?;
        self.facts.get(position.first)
    }

    /// A direct chat can test the base model's cooldown only when the catalog
    /// has exactly that route, not a choice between different variants.
    pub(super) fn only_base(&self, provider: &str, model: &str) -> bool {
        self.by_model
            .get(provider)
            .and_then(|rows| rows.get(model))
            .is_some_and(|entry| entry.only_base)
    }

    /// The providers with rows here, own or borrowed.
    pub(super) fn providers_with_rows(&self) -> impl Iterator<Item = &str> {
        self.by_model.keys().map(String::as_str)
    }

    /// The same catalog with other rows.
    #[cfg(test)]
    pub(super) fn with_facts(&self, facts: Vec<ModelFact>) -> Arc<Self> {
        Arc::new(Self {
            by_model: fact_index::index(&facts),
            spellings: SpellingIndex::of(&facts),
            facts,
            ..self.clone()
        })
    }
}

/// One count for the whole process, because a request handler runs on another
/// thread than the test that sends the request.
#[cfg(test)]
static CATALOG_BUILDS: AtomicU64 = AtomicU64::new(0);

#[cfg(test)]
#[path = "account_catalog_tests.rs"]
mod tests;
