//! `route.account_choices`: the accounts routing ranks for each provider,
//! named by the exact ids `accounts.order` and
//! `providers.<provider>.accounts.order` take, so a settings screen can offer
//! named choices for those lists.
//!
//! The vault lists credentials, and several credentials (for example two
//! seats of one business workspace) can share one routing account id. This
//! read groups the vault's credentials under the account ids routing itself
//! ranks, and attaches only display-safe vault metadata to each one.
//!
//! It answers from routing's in-memory vault listing and account state and
//! reads nothing from the store.

use std::collections::BTreeMap;

use cortexkit_claustrum_client::ListedCredential;
use cortexkit_role_routing::errors::Refusal;
use serde::Serialize;
use serde_json::{json, Value};

use super::{provider_refusal, refuse_unknown_members, store_refusal, Caller, Deps};

#[derive(Serialize)]
struct ProviderChoices {
    provider: String,
    accounts: Vec<AccountChoice>,
}

#[derive(Serialize)]
struct AccountChoice {
    account_id: String,
    kind: &'static str,
    sign_ins: Vec<SignIn>,
}

/// One vault credential behind an account. The credential id, secrets,
/// tokens and quota figures are deliberately absent: the reply is shown to
/// a person and sent to paired apps.
#[derive(Serialize)]
struct SignIn {
    #[serde(skip_serializing_if = "Option::is_none")]
    email: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    org_name: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    plan: Option<String>,
    /// The vault's reason the login can't be used right now, such as
    /// `needs_reauth`. Routing's own temporary blocks are not reported.
    #[serde(skip_serializing_if = "Option::is_none")]
    condition: Option<String>,
}

pub(super) fn list(params: &Value, caller: &Caller, deps: &Deps<'_>) -> Result<Value, Refusal> {
    // The reply names the person's logins, so only the person at this
    // computer, or a paired app through Connected Devices, may read it. An
    // agent's route is refused even when it is local.
    if !caller
        .binding
        .is_some_and(|(channel, epoch)| crate::head_choices::operator_route(channel, epoch))
    {
        return Err(provider_refusal(
            "not_permitted",
            "route.account_choices is available only to a local direct route that is not an agent's, or to a paired app through Connected Devices",
        ));
    }
    refuse_unknown_members(params, &["provider"])?;
    let wanted = match params.get("provider") {
        None | Some(Value::Null) => None,
        Some(Value::String(provider)) => Some(provider.as_str()),
        Some(_) => {
            return Err(Refusal::invalid_request(
                "provider",
                "provider must be a string naming a routing provider id",
            ))
        }
    };
    // Copy the account state before taking the credentials lock, so this read
    // never holds both locks at once.
    let quota = crate::ACCOUNT_QUOTA
        .get()
        .and_then(|state| state.lock().ok().map(|state| state.clone()))
        .unwrap_or_default();
    let credentials = deps.broca_credentials.lock().map_err(store_refusal)?;
    if credentials.listing_version().is_none() {
        let mut refusal = provider_refusal(
            "routing_not_ready",
            "Routing is still loading the vault's list of logins, so it can't list accounts yet. Try again in a second.",
        );
        refusal.detail.insert("retryable".into(), json!(true));
        refusal.detail.insert("retry_after_ms".into(), json!(1000));
        return Err(refusal);
    }
    let mut grouped = grouped(&credentials, &quota);
    if let Some(wanted) = wanted {
        grouped.retain(|provider, _| provider == wanted);
    }
    let providers: Vec<_> = grouped
        .into_iter()
        .map(|(provider, accounts)| ProviderChoices {
            provider,
            accounts: accounts
                .into_iter()
                .map(|(account_id, rows)| AccountChoice {
                    account_id,
                    kind: kind(rows[0]),
                    sign_ins: rows.into_iter().map(sign_in).collect(),
                })
                .collect(),
        })
        .collect();
    Ok(json!({ "providers": providers }))
}

/// The vault's logins by provider and by the account ids routing ranks, each
/// list with at least one login and in the order of the credential ids.
pub(super) fn grouped<'a>(
    credentials: &'a crate::broca_credentials::BrocaCredentials,
    quota: &crate::account_quota::AccountQuotaState,
) -> BTreeMap<String, BTreeMap<String, Vec<&'a ListedCredential>>> {
    // The same credential-to-account join account selection ranks by, so each
    // id here is one `accounts.order` can name.
    let account_ids = credentials.quota_account_ids(quota);
    let mut grouped: BTreeMap<String, BTreeMap<String, Vec<&ListedCredential>>> = BTreeMap::new();
    for row in credentials
        .listed_credentials()
        .iter()
        .filter(|row| ranked(row))
    {
        let account_id = crate::credential_fences::credential_account_id(&account_ids, &row.id)
            .unwrap_or_else(|| row.id.clone());
        for provider in credentials.listed_providers(row) {
            grouped
                .entry(provider)
                .or_default()
                .entry(account_id.clone())
                .or_default()
                .push(row);
        }
    }
    for rows in grouped.values_mut().flat_map(BTreeMap::values_mut) {
        rows.sort_by(|left, right| left.id.cmp(&right.id));
        // A vault row naming one provider twice still counts once.
        rows.dedup_by(|left, right| left.id == right.id);
    }
    grouped
}

/// The credentials account selection considers at all: active language-model
/// logins, keys and gateways, as `credential_serves_fact` requires before
/// asking about any one model. A login the vault marks with a condition stays
/// listed, because routing still ranks its position once it is usable again.
fn ranked(row: &ListedCredential) -> bool {
    row.state == "active"
        && row
            .categories
            .iter()
            .any(|category| matches!(category.as_str(), "llm-provider" | "llm-gateway"))
}

/// The vault's login kind. Older vault rows carry no auth method; their
/// credential type is the same distinction, as routing's key handling reads it.
/// Seats sharing an account share a kind, so the first row's kind names the
/// account.
pub(super) fn kind(row: &ListedCredential) -> &'static str {
    match row.auth_method.as_deref().unwrap_or(&row.credential_type) {
        "apikey" => "api_key",
        "gateway" => "gateway",
        _ => "sign_in",
    }
}

fn sign_in(row: &ListedCredential) -> SignIn {
    SignIn {
        email: row.email.clone(),
        org_name: row.org_name.clone(),
        plan: row.plan_tier.clone(),
        condition: row
            .condition
            .as_ref()
            .map(|condition| condition.reason.clone()),
    }
}
