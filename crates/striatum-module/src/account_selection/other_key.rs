use cortexkit_role_routing::service_tier::ServiceTier;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use striatum_store::{
    AccountAffinityRow, KeySearchCandidate, KeySearchPin, KeySearchRestriction, KeySearchSource,
};

use super::admission::{AccountForParams, AccountRefParams, CandidateParams, CandidatesParams};
use super::{
    call_log::SpendingAttribution, continuation::Inputs, RouteStateResult, RouteStateStoreError,
};
use crate::account_state::AccountCommand;

pub(crate) enum Source<T> {
    Valid(T),
    Missing,
    Invalid,
    CredentialNotLimited,
}

impl<T> Source<T> {
    pub(super) fn with_limited_key(
        limited_keys: &[String],
        credential: &str,
        valid: impl FnOnce() -> T,
    ) -> Self {
        if limited_keys.iter().any(|id| id == credential) {
            Self::Valid(valid())
        } else {
            Self::CredentialNotLimited
        }
    }
}

#[derive(Clone, Debug, Deserialize, Serialize)]
pub(super) struct Restriction {
    pub(super) candidates: Option<Vec<CandidateParams>>,
    pub(super) requested_account: Option<AccountRefParams>,
}

impl Restriction {
    pub(super) fn from_params(params: &AccountForParams) -> Self {
        Self {
            candidates: params.offered().map(|view| view.accounts.clone()),
            requested_account: params.requested_account.clone(),
        }
    }

    pub(super) fn intersect(mut self, new: Self) -> Self {
        self.candidates = match (self.candidates, new.candidates) {
            (Some(mut old), Some(new)) => {
                old.retain(|pair| new.contains(pair));
                Some(old)
            }
            (old, new) => old.or(new),
        };
        self.requested_account = match (self.requested_account, new.requested_account) {
            (Some(old), Some(new)) => {
                let conflicts = |old: Option<&str>, new: Option<&str>| matches!((old, new), (Some(old), Some(new)) if old != new);
                if conflicts(old.account_id.as_deref(), new.account_id.as_deref())
                    || conflicts(old.credential_id.as_deref(), new.credential_id.as_deref())
                {
                    self.candidates = Some(Vec::new());
                }
                Some(AccountRefParams {
                    account_id: old.account_id.or(new.account_id),
                    credential_id: old.credential_id.or(new.credential_id),
                })
            }
            (old, new) => old.or(new),
        };
        self
    }

    pub(super) fn allows(&self, account: &str, credential: &str) -> bool {
        self.candidates.as_ref().is_none_or(|pairs| {
            pairs
                .iter()
                .any(|pair| pair.account_id == account && pair.credential_id == credential)
        }) && self.requested_account.as_ref().is_none_or(|requested| {
            requested
                .account_id
                .as_deref()
                .is_none_or(|id| id == account)
                && requested
                    .credential_id
                    .as_deref()
                    .is_none_or(|id| id == credential)
        })
    }
}

pub(super) fn constrain(params: &mut AccountForParams, source: &KeySearchSource) {
    let original = Restriction {
        candidates: source.candidates.as_ref().map(|pairs| {
            pairs
                .iter()
                .map(|pair| CandidateParams {
                    account_id: pair.account_id.clone(),
                    credential_id: pair.credential_id.clone(),
                })
                .collect()
        }),
        requested_account: source
            .requested_account
            .as_ref()
            .map(|pin| AccountRefParams {
                account_id: pin.account_id.clone(),
                credential_id: pin.credential_id.clone(),
            }),
    };
    let restriction = original.intersect(Restriction::from_params(params));
    params.requested_account = restriction.requested_account;
    let digest = params
        .candidates
        .take()
        .map(|view| view.view_digest)
        .unwrap_or_default();
    params.candidates = restriction.candidates.map(|accounts| CandidatesParams {
        view_digest: digest,
        accounts,
    });
}
#[derive(Deserialize, Serialize)]
pub(super) struct ProvisionalPin {
    pub(super) baseline: Option<Baseline>,
    pub(super) affinity_model: String,
    pub(super) policy_version: u32,
}

#[derive(Deserialize, Serialize)]
pub(super) struct Baseline {
    pub(super) id: String,
    pub(super) generation: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) credential_id: Option<String>,
}

impl ProvisionalPin {
    pub(super) fn new(
        affinity: Option<&AccountAffinityRow>,
        affinity_model: &str,
        policy_version: u32,
    ) -> Self {
        Self {
            baseline: affinity.map(|row| Baseline {
                id: row.pin_id.clone(),
                generation: row.pin_generation,
                credential_id: None,
            }),
            affinity_model: affinity_model.to_owned(),
            policy_version,
        }
    }
}

/// Terms frozen by the source's allocator decision, not its selection decision.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct OpenTerms {
    pub(super) scope: SpendingAttribution,
    pub(super) paid: bool,
    pub(super) class: String,
    pub(super) tier: ServiceTier,
    pub(super) decision: Option<String>,
    pub(super) requested: Option<KeySearchRestriction>,
    pub(super) candidates: Option<Vec<KeySearchCandidate>>,
}

impl OpenTerms {
    pub(crate) fn load(context: Option<&str>, body: Option<&str>) -> Option<Self> {
        let context: Value = serde_json::from_str(context?).ok()?;
        let terms = Inputs::deserialize(context.get("continuation_input")?)
            .ok()?
            .search_terms()?;
        // The allocator stores the resolved account ids. A public restriction
        // absent from those resolved terms would leave the source underconstrained.
        if let Some(body) = body {
            let body: Value = serde_json::from_str(body).ok()?;
            if (!body["requested_account"].is_null() && terms.requested.is_none())
                || (!body["candidates"].is_null() && terms.candidates.is_none())
            {
                return None;
            }
        }
        Some(terms)
    }
}

pub(crate) fn running_source(
    tx: &AccountCommand<'_>,
    principal: &str,
    id: &str,
    limited_keys: &[String],
    params: &AccountForParams,
    call: &super::call_log::AccountCall,
) -> RouteStateResult<Source<KeySearchSource>> {
    let Some(row) = tx.admission(principal, id)? else {
        return Ok(Source::Missing);
    };
    let salt = tx
        .selection_salt()
        .ok_or_else(|| RouteStateStoreError::other("the account writer has no selection salt"))?;
    if !matches!(row.state.as_str(), "reserved" | "started" | "expired")
        || row.conversation_hash
            != super::conversation_hash(salt, principal, &params.conversation_key)
        || super::media_admission::has_metadata(&row.reply_json)
        || (row.started_at.is_none() && runner_pin(&row.reply_json).is_some())
    {
        return Ok(Source::Invalid);
    }
    let effective = tx
        .latest_used_continuation(principal, id)?
        .unwrap_or_else(|| row.clone());
    let Some(terms) = tx.search_terms(principal, id) else {
        return Ok(Source::Missing);
    };
    let Some(current) = tx.search_terms(principal, &effective.admission_id) else {
        return Ok(Source::Missing);
    };
    let Some(decision_id) = params.model_decision_id.as_ref() else {
        return Ok(Source::Invalid);
    };
    if effective.provider != super::normalize(&params.provider)
        || !effective.model.eq_ignore_ascii_case(&params.model)
        || params.service_tier.is_some_and(|tier| tier != current.tier)
        || terms.decision.as_ref() != Some(decision_id)
        || terms.scope != call.spending_attribution
        || current.scope != terms.scope
        || !current.paid
    {
        return Ok(Source::Invalid);
    }
    let distinct = limited_keys
        .iter()
        .collect::<std::collections::BTreeSet<_>>();
    if !(1..=64).contains(&limited_keys.len())
        || distinct.len() != limited_keys.len()
        || limited_keys.iter().any(String::is_empty)
    {
        return Ok(Source::CredentialNotLimited);
    }
    Ok(Source::with_limited_key(
        limited_keys,
        &effective.credential_id,
        || KeySearchSource {
            admission_id: id.to_owned(),
            conversation_hash: row.conversation_hash,
            provider: effective.provider,
            model: effective.model,
            tier: current.tier.as_str().to_owned(),
            decision_id: decision_id.clone(),
            payer: terms
                .scope
                .attributed_agent
                .as_ref()
                .and_then(|agent| serde_json::to_string(agent).ok()),
            project: terms.scope.project_id.clone(),
            payment_class: current.class.clone(),
            requested_account: terms.requested.clone(),
            candidates: terms.candidates.clone(),
            limited_keys: limited_keys.to_vec(),
            baseline: KeySearchPin {
                id: effective.pin_id,
                generation: effective.pin_generation,
                credential_id: effective.credential_id.clone(),
            },
        },
    ))
}

const RUNNER_PIN: &str = "_provisional_runner_pin";

pub(super) fn promote_pin(
    tx: &mut AccountCommand<'_>,
    grant: &striatum_store::AdmissionStateRow,
    pin: ProvisionalPin,
) -> RouteStateResult<bool> {
    let row = &grant.row;
    let now = tx.now_ms();
    let current = tx.affinity(&row.principal, &row.conversation_hash, &row.provider)?;
    let baseline = pin
        .baseline
        .as_ref()
        .map(|pin| (pin.id.as_str(), pin.generation));
    let current_pin = current
        .as_ref()
        .map(|pin| (pin.pin_id.as_str(), pin.pin_generation));
    let same_credential = pin
        .baseline
        .as_ref()
        .and_then(|pin| pin.credential_id.as_deref())
        .is_none_or(|id| current.as_ref().is_some_and(|row| row.credential_id == id));
    if same_credential
        && current_pin == baseline
        && current_pin.is_none_or(|(_, generation)| generation < row.pin_generation)
    {
        let binding_revision = match current {
            Some(ref pin) if pin.credential_id == row.credential_id => {
                pin.credential_binding_revision
            }
            Some(ref pin) => pin.credential_binding_revision + 1,
            None => 1,
        };
        // Install the pin before recording start evidence so the writer's
        // started count is keyed to the same pin a fresh load would see.
        if !tx.promote_grant_pin(
            &AccountAffinityRow {
                principal: row.principal.clone(),
                conversation_hash: row.conversation_hash.clone(),
                provider: row.provider.clone(),
                affinity_model: pin.affinity_model,
                pin_id: row.pin_id.clone(),
                pin_generation: row.pin_generation,
                account_id: row.account_id.clone(),
                credential_id: row.credential_id.clone(),
                credential_binding_revision: binding_revision,
                policy_version: pin.policy_version,
                initial_demand_bytes: row.request_bytes,
                created_at: row.committed_at,
                last_used_at: now,
                expires_at: now + super::AFFINITY_IDLE_MS,
                lease_valid_until: Some(
                    row.finished_at
                        .map_or(row.lease_valid_until, |at| at.min(row.lease_valid_until)),
                ),
            },
            baseline,
            grant,
        )? {
            return Err(RouteStateStoreError::other(
                "conversation pin changed inside the grant start transaction",
            ));
        }
        return Ok(true);
    }
    Ok(false)
}

pub(super) fn store_runner_pin(
    reply: &Value,
    source: &KeySearchSource,
    affinity_model: &str,
    policy_version: u32,
) -> String {
    let mut reply = reply.clone();
    reply[RUNNER_PIN] = serde_json::json!(ProvisionalPin {
        baseline: Some(Baseline {
            id: source.baseline.id.clone(),
            generation: source.baseline.generation,
            credential_id: Some(source.baseline.credential_id.clone()),
        }),
        affinity_model: affinity_model.to_owned(),
        policy_version,
    });
    reply.to_string()
}

pub(in crate::account_selection) fn runner_pin(reply: &str) -> Option<ProvisionalPin> {
    if !reply.contains(RUNNER_PIN) {
        return None;
    }
    let reply: Value = serde_json::from_str(reply).ok()?;
    ProvisionalPin::deserialize(reply.get(RUNNER_PIN)?).ok()
}

pub(crate) fn is_runner_grant(reply: &str) -> bool {
    runner_pin(reply).is_some()
}

pub(super) fn hide_runner_pin(reply: &mut Value) {
    if let Some(fields) = reply.as_object_mut() {
        fields.remove(RUNNER_PIN);
    }
}

pub(super) fn start_runner_grant(
    tx: &mut AccountCommand<'_>,
    grant: &striatum_store::AdmissionStateRow,
    run: Option<&str>,
) -> RouteStateResult<(bool, bool)> {
    let row = &grant.row;
    let now = tx.now_ms();
    if row.started_at.is_some() || !matches!(row.state.as_str(), "reserved" | "expired") {
        return Ok((false, false));
    }
    let pin = runner_pin(&row.reply_json).ok_or_else(|| {
        RouteStateStoreError::other("the provisional admission has no readable baseline")
    })?;
    if promote_pin(tx, grant, pin)? {
        let decision = grant.model_decision_id.as_deref().ok_or_else(|| {
            RouteStateStoreError::other("stored alternate-key grant has no model decision ID")
        })?;
        tx.bind_model_account(
            decision,
            &row.provider,
            &row.model,
            &row.account_id,
            &row.credential_id,
        )?;
    }
    let late = now >= row.admission_valid_until;
    let started =
        tx.start_admission(&row.principal, &row.admission_id, run, now, late, Some(row))?;
    Ok((started, late))
}
