//! Background publishers remember the supply they have made visible to routing.

use std::collections::{BTreeMap, BTreeSet, HashSet};

use crate::preferences_changed::Wake;
use crate::routing_v1::runners::RunnerServes;

pub(crate) struct Additions<T> {
    wake: Wake,
    previous: Option<BTreeSet<T>>,
}

impl<T: Ord> Additions<T> {
    pub(crate) fn new(wake: Wake) -> Self {
        Self {
            wake,
            previous: None,
        }
    }

    pub(crate) fn publish(&mut self, next: BTreeSet<T>) {
        let grew = self
            .previous
            .as_ref()
            .is_some_and(|old| !next.is_subset(old));
        self.previous = Some(next);
        if grew {
            self.wake.changed();
        }
    }
}

/// Provider, account, plan, and for a key the version stored in the vault.
type Login = (String, String, Option<String>, Option<String>);

pub(crate) struct Logins {
    entries: Additions<Login>,
    view: Option<String>,
}

impl Logins {
    pub(crate) fn new(wake: Wake) -> Self {
        Self {
            entries: Additions::new(wake),
            view: None,
        }
    }

    pub(crate) fn publish(&mut self, state: &crate::account_quota::AccountQuotaState) {
        let Some(listing) = &state.binding_listing else {
            return;
        };
        if self.view.as_ref() == Some(&listing.view) {
            return;
        }
        self.view = Some(listing.view.clone());
        let entries = listing
            .credentials
            .iter()
            .flat_map(|row| {
                let identity = state.credential_identities.get(&row.id).filter(|identity| {
                    // The vault can keep a login active that its provider
                    // refuses. It serves again once that mark is gone.
                    identity.active
                        && row.state == "active"
                        && row.condition.is_none()
                        && row.categories.iter().any(|category| {
                            matches!(category.as_str(), "llm-provider" | "llm-gateway")
                        })
                });
                identity.into_iter().flat_map(|identity| {
                    let key_version = crate::broca_credentials::api_key_refusal_fingerprint_of(row);
                    crate::broca_credentials::credential_providers(row, &state.catalog_providers)
                        .into_iter()
                        .map(move |provider| {
                            (
                                provider,
                                identity.account_id.clone(),
                                identity.plan_tier.clone(),
                                // Replacing a key ends the refusals of the old one.
                                key_version.clone(),
                            )
                        })
                })
            })
            .collect();
        self.entries.publish(entries);
    }
}

pub(crate) struct Runners {
    wake: Wake,
    loaded: bool,
    last_good: BTreeMap<String, RunnerServes>,
}

impl Runners {
    pub(crate) fn new(wake: Wake) -> Self {
        Self {
            wake,
            loaded: false,
            last_good: BTreeMap::new(),
        }
    }

    pub(crate) fn complete_pass(&mut self) {
        self.loaded = true;
    }

    pub(crate) fn expire(&mut self, now: i64) {
        self.last_good
            .retain(|_, serves| serves.has_fresh_list(now));
    }

    pub(crate) fn publish(&mut self, runner: &str, serves: Option<&RunnerServes>, now: i64) {
        if let Some(serves) = serves {
            let grew = self.loaded && serves.adds_supply(self.last_good.get(runner), now);
            // Compare with the runner's last successful description, also when
            // the runner was away from the daemon in between: coming back with
            // the same models is nothing new.
            self.last_good.insert(runner.to_owned(), serves.clone());
            if grew {
                self.wake.changed();
            }
        } else {
            self.last_good.remove(runner);
        }
    }
}

pub(crate) type ReadingKey = (String, String);

#[derive(Default)]
pub(crate) struct FirstReadings {
    wake: Wake,
    loaded: bool,
    seen: HashSet<ReadingKey>,
}

impl FirstReadings {
    pub(crate) fn new(wake: Wake) -> Self {
        Self {
            wake,
            ..Self::default()
        }
    }

    pub(crate) fn loaded(&self) -> bool {
        self.loaded
    }

    pub(crate) fn seen(&self, key: &ReadingKey) -> bool {
        self.seen.contains(key)
    }

    pub(crate) fn publish(&mut self, keys: Vec<ReadingKey>, reopened: bool, complete: bool) {
        let before = self.seen.len();
        self.seen.extend(keys);
        if reopened || (self.loaded && self.seen.len() != before) {
            self.wake.changed();
        }
        self.loaded |= complete;
    }
}

pub(crate) struct Catalog {
    entries: Additions<(String, String)>,
    generation: Option<striatum_store::CatalogFingerprintKey>,
    withdrawals: u64,
}

impl std::fmt::Debug for Catalog {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("CatalogSupply")
            .finish_non_exhaustive()
    }
}

impl Catalog {
    pub(crate) fn new(wake: Wake) -> Self {
        Self {
            entries: Additions::new(wake),
            generation: None,
            withdrawals: 0,
        }
    }

    pub(crate) fn withdrawn(&mut self, withdrawals: u64) {
        self.withdrawals = withdrawals;
        self.generation = None;
        self.entries.publish(BTreeSet::new());
    }

    pub(crate) fn publish(
        &mut self,
        catalog: &striatum_store::CatalogFactsSnapshot,
        credentials: &crate::BrocaCredentials,
        withdrawals: u64,
    ) {
        // A request can have seen a withdrawal that ended before the next poll.
        if self.withdrawals != withdrawals {
            self.withdrawn(withdrawals);
        }
        if self.generation.as_ref() == Some(&catalog.generation) {
            return;
        }
        self.generation = Some(catalog.generation.clone());
        self.entries.publish(
            catalog
                .facts
                .iter()
                .filter(|fact| {
                    !fact.decommissioned
                        && !credentials
                            .catalog_retirements
                            .contains(&fact.provider_id, &fact.model_id)
                })
                .map(|fact| (fact.provider_id.clone(), fact.model_id.clone()))
                .collect(),
        );
    }
}
