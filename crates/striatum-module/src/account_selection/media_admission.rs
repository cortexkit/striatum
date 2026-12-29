use super::admission::{request_pool, AccountForParams, AccountRefParams, CandidateParams};
use super::{conversation_hash, RouteStateResult, RouteStateStoreError};
use crate::account_state::AccountCommand;
use cortexkit_role_routing::account::AccountForRequest;
use cortexkit_role_routing::service_tier::ServiceTier;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};

const MEMBER: &str = "_media_admission";

#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum DecisionKind {
    Media,
    Other,
    Unbound,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
pub(crate) struct Request {
    kind: DecisionKind,
    provider: String,
    engine: String,
    effective_tier: ServiceTier,
}

impl Request {
    pub(crate) fn new(
        request: &AccountForRequest,
        kind: DecisionKind,
        decision_tier: Option<&str>,
    ) -> Self {
        Self {
            kind,
            // Preserve the declared pair even if the allocator later uses the
            // catalog's spelling for its rows.
            provider: request.provider.clone(),
            engine: request.model.clone(),
            effective_tier: request
                .service_tier
                .or_else(|| decision_tier.and_then(ServiceTier::parse))
                .unwrap_or(ServiceTier::Standard),
        }
    }
}

#[derive(Deserialize, Serialize)]
struct Restriction {
    candidates: Option<Vec<CandidateParams>>,
    requested_account: Option<AccountRefParams>,
}

#[derive(Deserialize, Serialize)]
struct Metadata {
    #[serde(flatten)]
    request: Request,
    decision_id: Option<String>,
    chosen_tier: ServiceTier,
    pool: Option<String>,
    restriction: Restriction,
    contacted_provider: bool,
}

pub(super) fn stored_reply(
    reply: &Value,
    params: &AccountForParams,
    provider: &str,
    admission: &striatum_core::accounts::Admission,
) -> String {
    let Some(request) = params.media.clone() else {
        return reply.to_string();
    };
    let restriction = if params.fork_of.is_some() {
        // A fork can start only on the credential it inherited.
        Restriction {
            candidates: None,
            requested_account: Some(AccountRefParams {
                account_id: None,
                credential_id: Some(admission.credential_id.clone()),
            }),
        }
    } else {
        Restriction {
            candidates: params.offered().map(|view| view.accounts.clone()),
            requested_account: params.requested_account.clone(),
        }
    };
    let mut reply = reply.clone();
    reply[MEMBER] = json!(Metadata {
        request,
        decision_id: params.model_decision_id.clone(),
        chosen_tier: params.service_tier_chosen.unwrap_or(ServiceTier::Standard),
        pool: request_pool(params.pool.as_deref(), provider, &params.model),
        restriction,
        contacted_provider: false,
    });
    reply.to_string()
}

pub(super) fn hide_metadata(reply: &mut Value) {
    if let Some(reply) = reply.as_object_mut() {
        reply.remove(MEMBER);
    }
}

pub(crate) fn contact_reply(reply: &str) -> RouteStateResult<Option<String>> {
    // Runner replies have no media member and never need to be decoded here.
    if !reply.contains(MEMBER) {
        return Ok(None);
    }
    let mut reply: Value = serde_json::from_str(reply).map_err(invalid_metadata)?;
    let Some(media) = reply.get_mut(MEMBER).and_then(Value::as_object_mut) else {
        return Ok(None);
    };
    if media.get("contacted_provider").and_then(Value::as_bool) == Some(true) {
        return Ok(None);
    }
    media.insert("contacted_provider".into(), json!(true));
    Ok(Some(reply.to_string()))
}

fn invalid_metadata(error: serde_json::Error) -> RouteStateStoreError {
    RouteStateStoreError::other(format!(
        "stored media admission metadata undecodable: {error}"
    ))
}

pub(crate) enum Original {
    Held,
    Missing,
    Invalid,
    CredentialNotLimited,
}

pub(crate) fn original(
    tx: &AccountCommand<'_>,
    principal: &str,
    id: &str,
    limited_keys: &[String],
    params: &AccountForParams,
) -> RouteStateResult<Original> {
    let Some(row) = tx.admission(principal, id)? else {
        return Ok(Original::Missing);
    };
    let reply: Value = serde_json::from_str(&row.reply_json).map_err(invalid_metadata)?;
    let Some(media) = reply.get(MEMBER) else {
        // An older reply doesn't establish how much work may already have run
        // or which credentials the caller allowed.
        return Ok(Original::Missing);
    };
    let media: Metadata = serde_json::from_value(media.clone()).map_err(invalid_metadata)?;
    let request = params.media.as_ref().expect("validated media request");
    let salt = tx.selection_salt().ok_or_else(|| {
        RouteStateStoreError::other("the account writer has no salt for a stored media admission")
    })?;
    if row.state != "reserved"
        || row.started_at.is_some()
        || row.finished_at.is_some()
        || row.released_at.is_some()
        || tx.now_ms() >= row.admission_valid_until
        || row.request_mode != "admit"
        || media.contacted_provider
        || row.conversation_hash != conversation_hash(salt, principal, &params.conversation_key)
        || media.request.kind != DecisionKind::Media
        || media.decision_id != params.model_decision_id
        || media.request.provider != request.provider
        || media.request.engine != request.engine
        || (request.effective_tier != media.request.effective_tier
            && request.effective_tier != media.chosen_tier)
        || params
            .pool
            .as_ref()
            .is_some_and(|pool| media.pool.as_ref() != Some(pool))
    {
        return Ok(Original::Invalid);
    }
    if !limited_keys.contains(&row.credential_id) {
        return Ok(Original::CredentialNotLimited);
    }
    Ok(Original::Held)
}
