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

/// Accounts that one more evaluation of the same request may use although their
/// readings close them.
#[derive(Clone, Debug, Default)]
pub(crate) struct Opened {
    pub(super) last_percent: BTreeSet<String>,
    pub(super) at_limit: BTreeSet<String>,
    /// The place that this request holds as the one let through: the provider
    /// in Usage Limits' name and the credential.
    place: Option<(String, String)>,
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
pub(super) struct Asker<'a> {
    /// The same for every repetition of one request.
    pub owner: &'a str,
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

/// Whether a stored selection's explanation says that the request or the
/// settings named its model. Its caller has no other model to go to.
pub(crate) fn model_was_pinned(explanation_json: Option<&str>) -> bool {
    explanation_json
        .and_then(|json| serde_json::from_str::<Value>(json).ok())
        .is_some_and(|explanation| {
            explanation[0]
                .as_str()
                .is_some_and(|line| line.starts_with(striatum_store::NAMED_MODEL_EXPLANATION))
        })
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

/// The request for `params` got no account. `usable` says which of the route's
/// logins it may use, beside the restrictions that `params` itself names.
pub(super) fn next(
    classes: &ClassContext,
    params: &AccountForParams,
    priced: bool,
    asker: &Asker<'_>,
    usable: impl Fn(&ListedCredential) -> bool,
) -> Next {
    let resets = &classes.quota.saved_resets;
    if let Some((provider, credential)) = &params.opened.place {
        // Let through, and still no account: something else is in the way.
        resets.not_sent(provider, credential, asker.owner);
        return Next::Refuse;
    }
    if !resets.can_help() {
        return Next::Refuse;
    }
    let (route_provider, model) = (normalize(&params.provider), normalize(&params.model));
    let Some(fact) = classes.fact_for(&route_provider, &model) else {
        return Next::Refuse;
    };
    let policy = classes.config.allocator_policy(&route_provider);
    let rows = classes.class(fact, priced).rows;
    let logins: Vec<_> = rows
        .into_iter()
        .filter(|row| {
            tier_pair_matches(params, classes.account_id(row), &row.id)
                && params
                    .bound_tier
                    .as_ref()
                    .is_none_or(|bound| bound.supports(&row.id))
                && usable(row)
                && !cannot_come_back(classes, params, &route_provider, &model, row)
        })
        .map(|row| {
            let refused = asker.refused_account == Some(classes.account_id(row));
            login(classes, fact, &policy, row, refused)
        })
        .collect();
    let reading = |account: &str| {
        crate::credential_fences::latest_reading_for_account(&classes.quota, account)
            .filter(|reading| resets.used_when_work_stops(&reading.provider))
    };
    let Some(provider) = logins
        .iter()
        .find_map(|login| Some(reading(login.account)?.provider.clone()))
    else {
        return Next::Refuse;
    };
    let entries: BTreeMap<&str, &Value> = logins
        .iter()
        .filter_map(|login| Some((login.account, &reading(login.account)?.entry)))
        .collect();
    let has_saved_reset = entries.values().any(|entry| shows_saved_reset(entry));
    // At its limit such an account goes on and charges the bought credit.
    let buys = |account: &str| {
        entries
            .get(account)
            .is_some_and(|entry| open_credit(entry).is_some_and(|credit| credit.spendable))
    };
    let last_percent: BTreeSet<_> = logins
        .iter()
        .filter(|login| login.standing == Standing::LastPercent)
        .map(|login| login.account)
        .filter(|account| !buys(account))
        .map(str::to_owned)
        .collect();
    if has_saved_reset
        && !last_percent.is_empty()
        && !last_percent.is_subset(&params.opened.last_percent)
    {
        return Next::Retry(Opened {
            last_percent,
            ..Opened::default()
        });
    }
    if logins
        .iter()
        .any(|login| login.standing != Standing::AtLimit)
    {
        return Next::Refuse;
    }
    let candidate = Candidate {
        question: Question {
            provider: provider.clone(),
            credential_refs: logins.iter().map(|login| login.row.id.clone()).collect(),
            model_window_ids: model_windows(entries.values().copied(), &model),
        },
        has_saved_reset,
        may_ask: asker.may_ask,
        unconfirmed: logins
            .iter()
            .filter(|login| {
                asker.may_be_let_through
                    && login.at_limit_by_reading
                    && !login.refused
                    && !buys(login.account)
            })
            .map(|login| login.row.id.clone())
            .collect(),
        states: logins
            .iter()
            .map(|login| {
                let mut state = entries
                    .get(login.account)
                    .map(|entry| used_percents(entry))
                    .unwrap_or_default();
                state.insert("refused".into(), u64::from(login.refused));
                (login.row.id.clone(), state)
            })
            .collect::<AccountStates>(),
    };
    match resets.help(&[candidate], asker.owner, classes.now_ms) {
        None => Next::Refuse,
        Some(Help::Wait(wait)) => Next::Wait(wait.retry_at_ms),
        Some(Help::LetThrough(credential)) => {
            let account = logins
                .iter()
                .find(|login| login.row.id == credential)
                .map(|login| login.account.to_owned());
            Next::Retry(Opened {
                last_percent: BTreeSet::new(),
                at_limit: account.into_iter().collect(),
                place: Some((provider, credential)),
            })
        }
    }
}

/// A login that waiting can't bring back: signed out, a key that the provider
/// refused, an empty credit, or an account that never serves this request.
fn cannot_come_back(
    classes: &ClassContext,
    params: &AccountForParams,
    provider: &str,
    model: &str,
    row: &ListedCredential,
) -> bool {
    let account = classes.account_id(row);
    let size = striatum_core::accounts::input_size_class(
        params
            .request_input_tokens
            .unwrap_or_else(|| params.initial_input_bytes.div_ceil(4)),
    );
    let refused_for_good = || {
        classes
            .refusals
            .iter()
            .any(|fence| fence.provider_id == provider && fence.credential_id == row.id)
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
            fact.provider == provider
                && fact.credential_id == row.id
                && (fact.model.is_empty() || fact.model == model)
        })
        || classes.size_refusals.iter().any(|fact| {
            fact.provider == provider
                && fact.model == model
                && fact.credential_id == row.id
                && fact.size_class == size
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

/// The check for `route.account_for`, with the request as it was refused.
pub(crate) fn after_refusal(mut params: AccountForParams, ctx: &Ctx<'_>) -> Next {
    let Some(classes) = &ctx.classes else {
        return Next::Refuse;
    };
    let Ok((_, _, class, _, bound_tier)) = prepare_roster(&params, ctx, true) else {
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
            owner: &owner,
            // A model that routing picked by itself isn't the only one that
            // could do the work: its caller selects again.
            may_ask: wanted && (!bound || head || params.model_pinned),
            may_be_let_through: wanted,
            refused_account: None,
        },
        |_| true,
    )
}
