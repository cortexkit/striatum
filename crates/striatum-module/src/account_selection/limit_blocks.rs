//! Logins that a provider refused for one model because of an account limit,
//! while their quota readings still show room: a spending wall, or a usage
//! limit that the reading lags behind. Stored as `non_quota_route` for an hour
//! at most, and then one request tests the login.
//!
//! The choice of a model leaves out such a login until its test is due, because
//! the choice must never send a job where the admission refuses it, and the rule
//! never lasts longer than that refusal.

use striatum_core::accounts::evidence::{hold_until, retry_after_with_jitter};

use super::*;

const KIND: &str = "non_quota_route";

/// The models with such a block by provider. Most have none, and they are told
/// apart without a look at each login.
#[derive(Default)]
pub(super) struct LimitedModels(
    std::collections::HashMap<String, std::collections::HashSet<String>>,
);

impl LimitedModels {
    pub(super) fn note(&mut self, origin: &striatum_store::FenceRecheck) {
        if let Some(model) = origin.model.as_ref().filter(|_| origin.kind == KIND) {
            self.0
                .entry(origin.provider.clone())
                .or_default()
                .insert(model.clone());
        }
    }

    fn contains(&self, provider: &str, model: &str) -> bool {
        self.0
            .get(provider)
            .is_some_and(|models| models.contains(model))
    }
}

pub(super) fn is_limit_block(origin: &striatum_store::FenceRecheck) -> bool {
    origin.kind == KIND
}

impl ClassContext {
    /// When this login may be tested again, if such a block closes it now. A
    /// due test, and one that this context's own request holds, close nothing.
    pub(super) fn limited_until(
        &self,
        provider: &str,
        model: &str,
        account: &str,
        credential: &str,
    ) -> Option<i64> {
        if !self.limited_models().contains(provider, model) {
            return None;
        }
        self.indexed_origins(provider, account, credential, model)
            .filter(|origin| {
                is_limit_block(origin)
                    && self.origin_applies(origin, provider, account, credential, model)
                    && !self.origin_due(origin, account, model)
            })
            .map(|origin| origin.due_at().max(self.now_ms + 1))
            .max()
    }

    /// Take these logins out of `build`. The answer names the accounts that
    /// have no other login left, each with the first time that one of its
    /// logins may be tested. A login that isn't blocked keeps its account.
    pub(super) fn skip_limited_logins(
        &self,
        build: &mut RosterBuild,
        provider: &str,
        model: &str,
    ) -> BTreeMap<String, i64> {
        let mut closed = BTreeMap::new();
        let Some(roster) = &mut build.roster else {
            return closed;
        };
        if !self.limited_models().contains(provider, model) {
            return closed;
        }
        roster.accounts.retain_mut(|account| {
            let id = &account.account_id;
            let mut first: Option<i64> = None;
            account.credentials.retain(|login| {
                let until = self.limited_until(provider, model, id, &login.credential_id);
                first = first.into_iter().chain(until).min();
                until.is_none()
            });
            match first.filter(|_| account.credentials.is_empty()) {
                Some(until) => {
                    closed.insert(id.clone(), until);
                    false
                }
                None => true,
            }
        });
        closed
    }

    /// Whether such a block closes a login of this account for some model.
    pub(crate) fn limit_reported(&self, provider: &str, account: &str) -> bool {
        self.rechecks.iter().any(|origin| {
            is_limit_block(origin)
                && origin.provider == provider
                && origin
                    .credential_id
                    .as_deref()
                    .and_then(|id| {
                        crate::credential_fences::credential_account_id(&self.account_ids, id)
                    })
                    .is_some_and(|id| id == account)
                && !self.origin_due(origin, account, origin.model.as_deref().unwrap_or(""))
        })
    }

    /// How long a request that names its model waits when nothing but such
    /// blocks closes every account for it. As behind a used-up quota window,
    /// each account has to come back within the caller's and the provider's
    /// longest wait, and an account order never waits.
    pub(crate) fn limit_hold(
        &self,
        provider: &str,
        model: &str,
        priced: bool,
        wait_max_s: u64,
        conversation: &str,
    ) -> Option<(i64, u64)> {
        let policy = self.config.allocator_policy_ref(provider);
        if policy.strategy == AccountStrategy::Ordered {
            return None;
        }
        let (roster, closed) = self.roster_and_fences_for(provider, model, priced);
        if roster
            .roster
            .is_none_or(|roster| !roster.accounts.is_empty())
        {
            return None;
        }
        let fenced = self.route_fenced_accounts(provider, model);
        let waits: Option<Vec<(i64, u64)>> = closed
            .into_iter()
            .map(|(account, until)| {
                let (until, seconds) = hold_until(ResetTime::At(until), self.now_ms)
                    .filter(|_| !fenced.contains_key(&account))?;
                let seconds = retry_after_with_jitter(conversation, seconds as f64);
                (seconds <= policy.max_hold_s.min(wait_max_s)).then_some((until, seconds))
            })
            .collect();
        waits?.into_iter().min()
    }
}
