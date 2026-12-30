//! What an account request does instead of ending when every account it may use
//! is at a limit of its provider.
//!
//! Runs only where a refusal is about to be answered, and reads memory only.
//! First the last percent that routing keeps back by itself is given up. Then,
//! when nothing but confirmed limits is in the way, the request waits while
//! Usage Limits uses a saved reset (see `crate::saved_resets`).

use super::*;
use crate::saved_resets::{AccountStates, Candidate, Help, Question, WAITING_FOR};
use cortexkit_claustrum_client::ListedCredential;
use striatum_core::accounts::limits::{limits, Limits};
use striatum_core::accounts::{GeneralWindow, PoolFloor, PoolKey};

/// Accounts that one more evaluation of the same request may use although their
/// readings close them.
#[derive(Clone, Debug, Default)]
pub(crate) struct Opened {
    pub(super) last_percent: BTreeSet<String>,
    pub(super) at_limit: BTreeSet<String>,
    pub(super) at_limit_opened_at: Option<i64>,
    /// The place that this request holds as the one let through: the provider
    /// in Usage Limits' name and the credential.
    place: Option<(String, String)>,
}

impl Opened {
    /// The accounts opened although they stand at 100 %.
    pub(crate) fn at_limit(&self) -> &BTreeSet<String> {
        &self.at_limit
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.last_percent.is_empty() && self.at_limit.is_empty()
    }

    pub(crate) fn contains(&self, account: &str) -> bool {
        self.last_percent.contains(account) || self.at_limit.contains(account)
    }
}

#[derive(Debug)]
pub(crate) enum Next {
    /// The refusal stands.
    Refuse,
    /// Evaluate the request once more with these accounts open.
    Retry(Opened),
    /// Answer "wait", until this time.
    Wait(i64),
}

/// Who asks, and what it may cause.
pub(crate) struct Asker<'a> {
    /// The same for every repetition of one request. `None` for a selection:
    /// it only looks whether a request could be let through, and the request
    /// for an account that follows takes the place.
    pub owner: Option<&'a str>,
    pub may_ask: bool,
    pub may_be_let_through: bool,
    /// The account whose limit the provider reported with this very request.
    pub refused_account: Option<&'a str>,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Standing {
    /// Closed by the provider's own limit.
    AtLimit,
    /// Closed only by the last percent that routing keeps back by itself.
    LastPercent,
    /// Open, or closed for a reason that a reset doesn't take away.
    Other,
}

struct Login<'a> {
    row: &'a ListedCredential,
    account: &'a str,
    standing: Standing,
    refused: bool,
    at_limit_by_reading: bool,
}

/// Whether a refusal could be worth a second look. Every other code says
/// something about the request or the setup, not about used-up accounts.
pub(crate) fn concerns(code: &str) -> bool {
    matches!(
        code,
        "account_pool_exhausted" | "account_pool_reserve_limited" | "account_hold"
    )
}

/// Whether a reported limit is one of the provider's usage windows.
pub(super) fn is_usage_window(
    limit_window: Option<&str>,
    pool: Option<&striatum_core::accounts::PoolKey>,
) -> bool {
    limit_window != Some("credit") && pool.is_some_and(|pool| pool.window_minutes.is_some())
}

/// What a request answers instead of `outcome`. Does nothing for an answer that
/// isn't a refusal over used-up accounts, or while no provider's saved resets
/// are used by themselves. The first refusal stands when nothing helps.
pub(crate) fn instead_of<T, E>(
    outcome: Result<T, E>,
    concerns: impl Fn(&E) -> bool,
    can_help: impl FnOnce() -> bool,
    mut examine: impl FnMut(Opened) -> Next,
    mut attempt: impl FnMut(Opened) -> Result<T, E>,
    wait: impl FnOnce(i64) -> E,
) -> Result<T, E> {
    let refusal = match outcome {
        Err(refusal) if concerns(&refusal) && can_help() => refusal,
        outcome => return outcome,
    };
    let mut opened = Opened::default();
    loop {
        match examine(opened) {
            Next::Refuse => return Err(refusal),
            Next::Wait(retry_at_ms) => return Err(wait(retry_at_ms)),
            Next::Retry(accounts) => match attempt(accounts.clone()) {
                Err(refusal) if concerns(&refusal) => opened = accounts,
                outcome => return outcome,
            },
        }
    }
}

/// One route that a request could take, with the logins it may use there.
/// Logins that waiting can't bring back are left out.
pub(crate) struct Route<'a> {
    model: String,
    logins: Vec<Login<'a>>,
}

impl Route<'_> {
    /// No login is left that a reset could open.
    pub(crate) fn is_lost(&self) -> bool {
        self.logins.is_empty()
    }
}

/// The logins of one route. `size` is the class of the request's input, where
/// it's known, and `just_refused` the account whose limit the provider reported
/// with this very request.
fn route<'a>(
    classes: &'a ClassContext,
    fact: &striatum_core::ModelFact,
    policy: &AllocatorPolicy,
    rows: Vec<&'a ListedCredential>,
    size: Option<u32>,
    just_refused: Option<&str>,
    usable: impl Fn(&ListedCredential) -> bool,
) -> Route<'a> {
    Route {
        model: fact.model_id.clone(),
        logins: rows
            .into_iter()
            .filter(|row| usable(row) && !cannot_come_back(classes, size, fact, row))
            .map(|row| {
                let refused = just_refused == Some(classes.account_id(row));
                login(classes, fact, policy, row, refused)
            })
            .collect(),
    }
}

/// The same for a selection, which knows neither the size of the input nor a
/// single account.
pub(crate) fn route_for_selection<'a>(
    classes: &'a ClassContext,
    fact: &striatum_core::ModelFact,
    priced: bool,
    restricted: bool,
) -> Route<'a> {
    let route_id = fact.route_id();
    let policy = classes.config.allocator_policy_ref(&fact.provider_id);
    route(
        classes,
        fact,
        policy,
        if restricted {
            classes.nothing_extra_class(fact, priced)
        } else {
            classes.request_class(fact, priced, classes.selection_blocks_payment(fact))
        }
        .rows,
        None,
        None,
        |row| {
            classes.service_tier_allows(route_id.capacity(), &row.id)
                && (!restricted || row.condition.is_none())
                && (!restricted
                    || !classes.selection_blocks_payment(fact)
                    || project_covered_login(row))
        },
    )
}

/// The request for `params` got no account. `usable` says which of the route's
/// logins it may use, beside the restrictions that `params` itself names.
pub(super) fn next(
    classes: &ClassContext,
    params: &AccountForParams,
    priced: bool,
    asker: &Asker<'_>,
    usable: impl Fn(&ListedCredential) -> bool,
) -> Next {
    let Some(fact) = classes.fact_for(&normalize(&params.provider), &params.model) else {
        return Next::Refuse;
    };
    let size = striatum_core::accounts::input_size_class(
        params
            .request_input_tokens
            .unwrap_or_else(|| params.initial_input_bytes.div_ceil(4)),
    );
    let mut policy = classes.config.allocator_policy(&fact.provider_id);
    let keep_free = params.keep_free_percent(Some(classes));
    if keep_free > 0.0 && !params.moves_a_run() {
        // A reset of another window doesn't open the share of the week that a
        // person keeps from this work. A run that moves may use it.
        policy.pool_floors.push(PoolFloor {
            key: PoolKey::general(GeneralWindow::SevenDay),
            remaining_percent: keep_free,
        });
    }
    let find = || {
        vec![route(
            classes,
            fact,
            &policy,
            if params.cost_restriction.is_some() {
                classes.nothing_extra_class(fact, priced)
            } else {
                classes.request_class(fact, priced, params.decision.project_nonpayable())
            }
            .rows,
            Some(size),
            asker.refused_account,
            |row| {
                tier_pair_matches(params, classes.account_id(row), &row.id)
                    && (params.cost_restriction.is_none()
                        || !params.decision.project_nonpayable()
                        || project_covered_login(row))
                    && params
                        .bound_tier
                        .as_ref()
                        .is_none_or(|bound| bound.supports(&row.id))
                    && usable(row)
            },
        )]
    };
    next_for(classes, find, &params.opened, asker)
}

fn project_covered_login(row: &ListedCredential) -> bool {
    !crate::routing_v1::budget::pays_for_use(row.auth_method.as_deref(), false, || true)
}

/// The routes of one provider of saved resets that stand in a request's way.
struct Group<'a> {
    provider: &'a str,
    routes: Vec<&'a Route<'a>>,
    entries: BTreeMap<&'a str, &'a Value>,
}

impl<'a> Group<'a> {
    fn logins(&self) -> impl Iterator<Item = &'a Login<'a>> + '_ {
        self.routes.iter().flat_map(|route| &route.logins)
    }

    fn has_saved_reset(&self) -> bool {
        self.entries.values().any(|entry| shows_saved_reset(entry))
    }

    /// At its limit such an account goes on and charges the bought credit.
    fn buys(&self, account: &str) -> bool {
        self.entries
            .get(account)
            .is_some_and(|entry| open_credit(entry).is_some_and(|credit| credit.spendable))
    }

    fn candidate(&self, asker: &Asker<'_>) -> Candidate {
        // The accounts with a saved reset first: if a question can't name every
        // account, it must not leave out the ones that it is about.
        let mut credential_refs: Vec<String> = Vec::new();
        let mut without_reset: Vec<String> = Vec::new();
        let mut unconfirmed: Vec<String> = Vec::new();
        let mut states = AccountStates::new();
        let refused = |id: &str| {
            self.logins()
                .any(|login| login.row.id == id && login.refused)
        };
        for login in self.logins() {
            let id = &login.row.id;
            if asker.may_be_let_through
                && login.at_limit_by_reading
                && !refused(id)
                && !self.buys(login.account)
                && !unconfirmed.contains(id)
            {
                unconfirmed.push(id.clone());
            }
            if states.contains_key(id) {
                continue;
            }
            let entry = self.entries.get(login.account);
            if entry.is_some_and(|entry| shows_saved_reset(entry)) {
                credential_refs.push(id.clone());
            } else {
                without_reset.push(id.clone());
            }
            let mut state = entry.map(|entry| used_percents(entry)).unwrap_or_default();
            state.insert("refused".into(), u64::from(refused(id)));
            states.insert(id.clone(), state);
        }
        credential_refs.append(&mut without_reset);
        let windows: BTreeSet<_> = self
            .routes
            .iter()
            .flat_map(|route| model_windows(self.entries.values().copied(), &route.model))
            .collect();
        Candidate {
            question: Question::new(
                self.provider.to_owned(),
                credential_refs,
                windows.into_iter().collect(),
            ),
            has_saved_reset: self.has_saved_reset(),
            may_ask: asker.may_ask,
            unconfirmed,
            states,
        }
    }
}

/// What a request does when it could take one of these routes, best first, and
/// none has an account for it. `opened` is what its last evaluation opened.
pub(crate) fn next_for<'a>(
    classes: &'a ClassContext,
    routes: impl FnOnce() -> Vec<Route<'a>>,
    opened: &Opened,
    asker: &Asker<'_>,
) -> Next {
    next_for_with_snapshot(classes, routes, opened, asker, None)
}

pub(crate) fn next_for_with_snapshot<'a>(
    classes: &'a ClassContext,
    routes: impl FnOnce() -> Vec<Route<'a>>,
    opened: &Opened,
    asker: &Asker<'_>,
    captured: Option<&crate::saved_resets::SavedResetSnapshot>,
) -> Next {
    let resets = &classes.quota.saved_resets;
    if let Some((provider, credential, owner)) = opened
        .place
        .as_ref()
        .and_then(|(provider, credential)| Some((provider, credential, asker.owner?)))
        .filter(|_| captured.is_none())
    {
        resets.not_sent(provider, credential, owner);
    }
    if !opened.at_limit.is_empty()
        || !captured.map_or_else(|| resets.can_help(), |snapshot| snapshot.can_help())
    {
        // Let through, and still no account: something else is in the way.
        return Next::Refuse;
    }
    let routes = routes();
    let mut groups: Vec<Group<'_>> = Vec::new();
    for route in &routes {
        let readings: Vec<_> = route
            .logins
            .iter()
            .filter_map(|login| {
                crate::credential_fences::latest_reading_for_account(&classes.quota, login.account)
                    .filter(|reading| {
                        captured.map_or_else(
                            || resets.used_when_work_stops(&reading.provider),
                            |snapshot| snapshot.used_when_work_stops(&reading.provider),
                        )
                    })
                    .map(|reading| (login.account, reading))
            })
            .collect();
        let Some((_, first)) = readings.first() else {
            continue;
        };
        let at = groups
            .iter()
            .position(|group| group.provider == first.provider)
            .unwrap_or_else(|| {
                groups.push(Group {
                    provider: &first.provider,
                    routes: Vec::new(),
                    entries: BTreeMap::new(),
                });
                groups.len() - 1
            });
        groups[at].routes.push(route);
        groups[at].entries.extend(
            readings
                .iter()
                .map(|(account, reading)| (*account, &reading.entry)),
        );
    }
    let last_percent: BTreeSet<_> = groups
        .iter()
        .filter(|group| group.has_saved_reset())
        .flat_map(|group| {
            group
                .logins()
                .filter(|login| login.standing == Standing::LastPercent)
                .filter(|login| !group.buys(login.account))
                .map(|login| login.account.to_owned())
        })
        .collect();
    if !last_percent.is_empty() && !last_percent.is_subset(&opened.last_percent) {
        return Next::Retry(Opened {
            last_percent,
            ..Opened::default()
        });
    }
    if routes
        .iter()
        .flat_map(|route| &route.logins)
        .any(|login| login.standing != Standing::AtLimit)
    {
        return Next::Refuse;
    }
    let candidates: Vec<_> = groups.iter().map(|group| group.candidate(asker)).collect();
    let help = match captured {
        Some(snapshot) => snapshot.wait(&candidates, classes.now_ms),
        None => resets.help(&candidates, asker.owner, classes.now_ms),
    };
    match help {
        None => Next::Refuse,
        Some(Help::Wait(wait)) => Next::Wait(wait.retry_at_ms),
        Some(Help::LetThrough(credential)) => {
            let found = groups.iter().find_map(|group| {
                let login = group.logins().find(|login| login.row.id == credential)?;
                Some((group.provider.to_owned(), login.account.to_owned()))
            });
            let Some((provider, account)) = found else {
                return Next::Refuse;
            };
            Next::Retry(Opened {
                last_percent: BTreeSet::new(),
                at_limit: BTreeSet::from([account]),
                at_limit_opened_at: Some(classes.now_ms),
                place: asker.owner.map(|_| (provider, credential)),
            })
        }
    }
}

/// A login that waiting can't bring back: signed out, a key that the provider
/// refused, an empty credit, or an account that never serves this request.
fn cannot_come_back(
    classes: &ClassContext,
    size: Option<u32>,
    fact: &striatum_core::ModelFact,
    row: &ListedCredential,
) -> bool {
    let (provider, model) = (&fact.provider_id, &fact.model_id);
    let account = classes.account_id(row);
    let refused_for_good = || {
        classes
            .refusals
            .iter()
            .any(|fence| fence.provider_id == *provider && fence.credential_id == row.id)
            && !classes
                .indexed_origins(provider, account, &row.id, model)
                .any(|origin| {
                    origin.kind == "credential"
                        && origin.quota
                        && origin.credential_id.as_deref() == Some(&row.id)
                })
    };
    row.state != "active"
        || row.condition.is_some()
        || refused_for_good()
        || classes.eligibility.iter().any(|fact| {
            fact.provider == *provider
                && fact.credential_id == row.id
                && (fact.model.is_empty() || fact.model == *model)
        })
        || classes.size_refusals.iter().any(|fact| {
            fact.provider == *provider
                && fact.model == *model
                && fact.credential_id == row.id
                && Some(fact.size_class) == size
        })
}

fn login<'a>(
    classes: &'a ClassContext,
    fact: &striatum_core::ModelFact,
    policy: &AllocatorPolicy,
    row: &'a ListedCredential,
    just_refused: bool,
) -> Login<'a> {
    let (provider, model) = (&fact.provider_id, &fact.model_id);
    let account = classes.account_id(row);
    let origins: Vec<_> = classes
        .indexed_origins(provider, account, &row.id, model)
        .filter(|origin| {
            classes.origin_applies(origin, provider, account, &row.id, model)
                && !classes.origin_recovered(origin, account)
        })
        .collect();
    // Somebody is finding out right now whether this account serves again.
    let tested = !just_refused
        && (origins.iter().any(|origin| {
            // A test that failed left newer evidence without a claim, and one
            // that went well took the block away.
            origin.quota
                && origin.last_claimed_at.is_some()
                && origin.next_recheck_at > classes.now_ms
                && !(origin.claim_owner.is_some() && origin.claim_owner == classes.probe_owner)
        }) || (classes.probe_eligible(provider, model, &row.id)
            && classes.probe_reserved_until(provider, &row.id).is_some()));
    let refused = just_refused || origins.iter().any(|origin| confirms_window(origin));
    let limits = classes
        .view(row, fact)
        .quota
        .map(|reading| limits(&reading, model, classes.now_ms, policy))
        .unwrap_or_default();
    let standing = match limits {
        _ if tested => Standing::Other,
        // Such an account stays closed after its reset.
        Limits {
            set_reserve: true, ..
        } => Standing::Other,
        _ if refused || limits.at_limit => Standing::AtLimit,
        Limits {
            built_in_reserve: true,
            ..
        } => Standing::LastPercent,
        _ => Standing::Other,
    };
    Login {
        row,
        account,
        standing,
        refused,
        at_limit_by_reading: limits.at_limit,
    }
}

/// Whether the provider refused the account with one of its usage windows. A
/// refusal that the last reading contradicted counts when that window stood
/// above half: the reading lagged behind.
fn confirms_window(origin: &striatum_store::FenceRecheck) -> bool {
    if let Some((_, used)) = contradicted_limit(origin) {
        return !striatum_core::accounts::pools::at_most_half(used);
    }
    if origin.kind != "account" {
        return false;
    }
    let Ok(evidence) = serde_json::from_str::<Value>(&origin.evidence) else {
        return false;
    };
    match limit_window::detail_window(&evidence) {
        Some(window) => window != "credit",
        None => serde_json::from_value::<Fence>(evidence)
            .is_ok_and(|fence| is_usage_window(None, fence.pool.as_ref())),
    }
}

/// `insula` counts saved resets in total and, for Claude, per kind. Which one
/// fits is its decision.
fn shows_saved_reset(entry: &Value) -> bool {
    let resets = &entry["savedResets"];
    let some = |count: &Value| count.as_u64().is_some_and(|count| count > 0);
    some(&resets["availableCount"])
        || resets["kinds"]
            .as_array()
            .is_some_and(|kinds| kinds.iter().any(|kind| some(&kind["availableCount"])))
}

/// Every window of a reading by name, with the percent the provider reports.
fn windows(entry: &Value) -> impl Iterator<Item = (&str, &Value)> {
    let usage = &entry["usage"];
    let general = ["primary", "secondary", "tertiary"]
        .into_iter()
        .map(move |name| (name, &usage[name]));
    let extra = usage["extraRateWindows"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(|extra| Some((extra["id"].as_str()?, &extra["window"])));
    general
        .chain(extra)
        .filter(|(_, window)| window.is_object())
}

fn used_percents(entry: &Value) -> BTreeMap<String, u64> {
    windows(entry)
        .filter_map(|(name, window)| {
            let used = window["rawUsedPercent"]
                .as_f64()
                .or_else(|| window["usedPercent"].as_f64())?;
            Some((name.to_owned(), used.to_bits()))
        })
        .collect()
}

/// The windows of single models that this work counts against.
fn model_windows<'a>(entries: impl Iterator<Item = &'a Value>, model: &str) -> Vec<String> {
    let ids: BTreeSet<_> = entries
        .flat_map(|entry| entry["usage"]["extraRateWindows"].as_array())
        .flatten()
        .filter_map(|extra| extra["id"].as_str())
        .filter(|id| striatum_core::accounts::types::model_matches_scope(model, id))
        .map(str::to_owned)
        .collect();
    ids.into_iter().collect()
}

/// The answer of a request that waits: the form of a full place, which every
/// caller knows, with the reason beside it.
pub(crate) fn wait_reply(retry_at_ms: i64, now_ms: i64) -> OpReply {
    let retry_after_s = (retry_at_ms.saturating_sub(now_ms).max(0) as u64).div_ceil(1_000);
    OpReply::typed(
        "concurrency_full",
        "Every account that this request may use is at its limit, and a saved reset is being used. Ask again at reset_at_ms.",
        json!({
            "code": "concurrency_full",
            "retry_after_s": retry_after_s,
            "decision_id": null,
            "exclusions": [],
            "reset_at_ms": retry_at_ms,
            "waiting_for": WAITING_FOR,
        }),
    )
}

pub(super) type ForkLoginSlot = std::sync::Arc<std::sync::Mutex<Option<CandidateRef>>>;

/// The check for `route.account_for`, with the request as it was refused.
pub(crate) fn after_refusal(mut params: AccountForParams, ctx: &Ctx<'_>) -> Next {
    // A renewal starts nothing, so no saved reset is worth spending on it.
    if params.mode == RequestMode::Renew {
        return Next::Refuse;
    }
    params.recover_derived_cost();
    let parent = params
        .call
        .as_ref()
        .and_then(|call| call.fork_reset_login())
        .or_else(|| {
            params
                .fork_reset_login
                .as_ref()
                .and_then(|slot| slot.lock().unwrap().clone())
        });
    if params.fork_of.is_some() && params.cost_restriction.is_some() && parent.is_none() {
        // The failure may have happened before the writer resolved the parent.
        // Keep that refusal rather than asking about another login.
        return Next::Refuse;
    }
    if let Some(fork) = params.fork_of.as_ref().filter(|_| parent.is_some()) {
        // The writer records the parent account and credential only for a
        // restricted fork. The reparsed body may not state an inherited rule.
        params
            .cost_restriction
            .get_or_insert_with(|| admission::cost::CostFact {
                rule: striatum_store::CostRestriction::NothingExtra,
                source: admission::cost::CostSource::ParentAdmission {
                    id: fork.admission_id.clone(),
                },
            });
    }
    let Some(classes) = &ctx.classes else {
        return Next::Refuse;
    };
    params.use_catalog_spelling(Some(classes));
    let Ok((_, _, class, bound_tier)) = prepare_roster(&params, ctx, true) else {
        return Next::Refuse;
    };
    params.bound_tier = bound_tier.filter(|bound| !bound.tier.is_standard());
    let bound = params.model_decision_id.is_some();
    let head = params.call.as_ref().is_some_and(|call| call.head_call);
    let wanted = !bound
        || head
        || params
            .call
            .as_ref()
            .is_some_and(|call| call.declares_wanted_work(&classes.config));
    let owner = params.admission_id.clone();
    next(
        classes,
        &params,
        class == striatum_core::accounts::AllowedAccountClass::PricedPerTokenOnly,
        &Asker {
            owner: Some(&owner),
            // A model that routing picked by itself isn't the only one that
            // could do the work: its caller selects again.
            may_ask: wanted && (!bound || head || params.decision.model_was_named()),
            may_be_let_through: wanted && params.cost_restriction.is_none(),
            refused_account: None,
        },
        |row| {
            parent.as_ref().is_none_or(|login| {
                login.account_id == classes.account_id(row) && login.credential_id == row.id
            })
        },
    )
}

#[cfg(test)]
#[path = "saved_reset_tests.rs"]
mod tests;
