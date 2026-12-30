use super::admission::{request_pool, AccountForParams, AccountRefParams, CandidateParams};
use super::{
    class_context::media_credential_serves, conversation_hash, normalize, CommandContext, Ctx,
    OpReply, RouteStateResult, RouteStateStoreError,
};
use crate::account_state::AccountCommand;
use cortexkit_role_routing::account::AccountForRequest;
use cortexkit_role_routing::service_tier::ServiceTier;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::collections::BTreeSet;
use striatum_store::{AccountAffinityRow, AdmissionStateRow};

#[path = "media_renewal.rs"]
pub(super) mod renewal;
pub(crate) use renewal::check_before_refusing as check_renewal_before_refusing;

const MEMBER: &str = "_media_admission";
pub(crate) const FROZEN_RENEWAL_TIER: &str = "_frozen_renewal_tier";

#[cfg(test)]
#[path = "media_admission_tests.rs"]
mod tests;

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
    #[serde(skip)]
    restriction: Option<Restriction>,
    #[serde(skip)]
    pub(crate) decision_expires_at: Option<i64>,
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
            restriction: None,
            decision_expires_at: None,
        }
    }
}

#[derive(Clone, Debug, Deserialize, Serialize)]
pub(super) struct Restriction {
    candidates: Option<Vec<CandidateParams>>,
    requested_account: Option<AccountRefParams>,
}

impl Restriction {
    fn from_params(params: &AccountForParams) -> Self {
        Self {
            candidates: params.offered().map(|view| view.accounts.clone()),
            requested_account: params.requested_account.clone(),
        }
    }

    fn intersect(mut self, new: Self) -> Self {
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

#[derive(Deserialize, Serialize)]
struct Metadata {
    #[serde(flatten)]
    request: Request,
    decision_id: Option<String>,
    chosen_tier: ServiceTier,
    pool: Option<String>,
    restriction: Restriction,
    contacted_provider: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    provisional_pin: Option<ProvisionalPin>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    renewal_owner: Option<String>,
}

#[derive(Deserialize, Serialize)]
pub(super) struct ProvisionalPin {
    baseline: Option<Baseline>,
    affinity_model: String,
    policy_version: u32,
}

#[derive(Deserialize, Serialize)]
struct Baseline {
    id: String,
    generation: u64,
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
            }),
            affinity_model: affinity_model.to_owned(),
            policy_version,
        }
    }
}

pub(crate) fn has_provisional_pin(reply: &str) -> bool {
    reply.contains(MEMBER)
        && serde_json::from_str::<Value>(reply)
            .is_ok_and(|reply| reply[MEMBER]["provisional_pin"].is_object())
}

pub(crate) fn has_metadata(reply: &str) -> bool {
    reply.contains(MEMBER)
        && serde_json::from_str::<Value>(reply).is_ok_and(|reply| {
            reply[MEMBER]
                .as_object()
                .is_some_and(|media| !renewal_link_only(media))
        })
}

fn renewal_link_only(media: &serde_json::Map<String, Value>) -> bool {
    media.len() == 1 && media.contains_key("renewal_owner")
}

/// A grant may start from its reservation or report a start that preceded a
/// finish already recorded while it was held. Neither case can resurrect a
/// grant whose reservation lapsed or was released before the job ran.
pub(super) fn start_grant(
    tx: &mut AccountCommand<'_>,
    grant: &AdmissionStateRow,
    run: Option<&str>,
) -> RouteStateResult<bool> {
    let row = &grant.row;
    let now = tx.now_ms();
    let held = row.state == "reserved" && now < row.admission_valid_until;
    let finished_while_held = row.state == "finished"
        && row.run_id.is_none()
        && row
            .finished_at
            .is_some_and(|at| at < row.admission_valid_until);
    if row.started_at.is_some() || row.released_at.is_some() || !(held || finished_while_held) {
        return Ok(false);
    }

    let reply: Value = serde_json::from_str(&row.reply_json).map_err(invalid_metadata)?;
    let pin: ProvisionalPin = serde_json::from_value(reply[MEMBER]["provisional_pin"].clone())
        .map_err(invalid_metadata)?;
    let current = tx.affinity(&row.principal, &row.conversation_hash, &row.provider)?;
    let baseline = pin
        .baseline
        .as_ref()
        .map(|pin| (pin.id.as_str(), pin.generation));
    let current_pin = current
        .as_ref()
        .map(|pin| (pin.pin_id.as_str(), pin.pin_generation));
    if current_pin == baseline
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
    }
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
    tx.start_admission(
        &row.principal,
        &row.admission_id,
        run,
        now,
        false,
        Some(row),
    )
}

/// A provisional pin's lease cannot outlive an unstarted reservation. The
/// advertised lease remains available for exact replay of the grant.
pub(crate) fn provisional_lease_end(
    mut end: i64,
    admission_valid_until: i64,
    started_at: Option<i64>,
    released_at: Option<i64>,
    now: i64,
) -> i64 {
    if started_at.is_none() && now >= admission_valid_until {
        end = end.min(admission_valid_until);
    }
    if let Some(released) = released_at {
        end = end.min(released);
    }
    end
}

pub(super) fn stored_reply(
    reply: &Value,
    params: &AccountForParams,
    provider: &str,
    admission: &striatum_core::accounts::Admission,
    provisional_pin: Option<ProvisionalPin>,
    renewal_owner: Option<&str>,
) -> String {
    let Some(mut request) = params.media.clone() else {
        if let Some(owner) = renewal_owner {
            // Use the same stored owner link as media renewals so the receipt
            // is not counted as new work and closes with the admission.
            let mut reply = reply.clone();
            reply[MEMBER] = json!({"renewal_owner": owner});
            return reply.to_string();
        }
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
        request
            .restriction
            .take()
            .unwrap_or_else(|| Restriction::from_params(params))
    };
    let mut reply = reply.clone();
    reply[MEMBER] = json!(Metadata {
        request,
        decision_id: params.model_decision_id.clone(),
        chosen_tier: params.service_tier_chosen.unwrap_or(ServiceTier::Standard),
        pool: request_pool(params.pool.as_deref(), provider, &params.model),
        restriction,
        contacted_provider: false,
        provisional_pin,
        renewal_owner: renewal_owner.map(str::to_owned),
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
    if renewal_link_only(media) {
        return Ok(None);
    }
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
    Held(HeldOriginal),
    Missing,
    Invalid,
    CredentialNotLimited,
}

pub(crate) struct HeldOriginal {
    metadata: Metadata,
    pub(super) conversation_hash: String,
}

impl HeldOriginal {
    pub(super) fn constrain(self, params: &mut AccountForParams) -> Restriction {
        let restriction = self
            .metadata
            .restriction
            .intersect(Restriction::from_params(params));
        let media = params.media.as_mut().expect("validated media request");
        // A later search can still repeat the tier originally requested, even
        // if this step asked for the tier the allocator chose instead.
        media.effective_tier = self.metadata.request.effective_tier;
        media.restriction = Some(restriction.clone());
        params.service_tier_chosen = Some(self.metadata.chosen_tier);
        params.pool = self.metadata.pool;
        restriction
    }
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
    let Some(media) = reply
        .get(MEMBER)
        .filter(|media| !media.as_object().is_some_and(renewal_link_only))
    else {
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
    Ok(Original::Held(HeldOriginal {
        metadata: media,
        conversation_hash: row.conversation_hash,
    }))
}

pub(crate) struct SearchContext(CommandContext);

pub(crate) enum Search {
    Grant(Value),
    Empty { keys_exhausted: bool },
    Unavailable(OpReply),
}

impl SearchContext {
    pub(crate) fn new(mut ctx: Ctx<'_>, params: &AccountForParams) -> Self {
        if let Some(classes) = &mut ctx.classes {
            classes.probe_owner = params.model_decision_id.clone();
        }
        Self(ctx.command_context())
    }

    pub(crate) fn classes(&self) -> Option<&super::ClassContext> {
        self.0.classes.as_ref()
    }

    pub(crate) fn search(
        &mut self,
        tx: &mut AccountCommand<'_>,
        principal: &str,
        mut params: AccountForParams,
        original: HeldOriginal,
        limited_keys: &[String],
    ) -> RouteStateResult<Search> {
        let ctx = &mut self.0;
        ctx.now_ms = tx.now_ms();
        // The v1 ledger compares the normalized public request, including its
        // nested other_key. This prefix keeps the allocator's fingerprint
        // distinct from an ordinary admit racing for the same ID.
        let fingerprint = format!("other_key:{}", super::admission::fingerprint(&params));
        params.use_catalog_spelling(ctx.classes.as_ref());
        let hash = original.conversation_hash.clone();
        let classes = ctx
            .classes
            .as_ref()
            .expect("media search has a listing context");
        super::admission::resolve_candidate_accounts(&mut params, classes);
        let restriction = original.constrain(&mut params);
        let tier = params
            .service_tier_chosen
            .expect("the original has a chosen tier");
        let provider = normalize(&params.provider);
        let fact = classes
            .engine_fact
            .as_deref()
            .expect("media search has an engine");
        if let Err(reply) = super::admission::check_tier_inputs(
            &params,
            Some(classes),
            ctx.now_ms,
            Some(tier.as_str()),
        ) {
            return Ok(Search::Unavailable(reply));
        }
        let registry = (!tier.is_standard()).then(|| classes.runner_registry());
        // The applicable set is independent of temporary blocks and caps. A
        // key that failed either check was never ruled out by the caller.
        let applicable: BTreeSet<_> = classes
            .credentials
            .listed_credentials()
            .iter()
            .filter(|row| {
                media_credential_serves(row, &fact.provider_id)
                    && !classes.withheld_credit.contains_key(&row.id)
                    && restriction.allows(classes.account_id(row), &row.id)
                    && (tier.is_standard()
                        || registry
                            .as_ref()
                            .and_then(|registry| registry.get(&params.caller.runner))
                            .is_some_and(|runner| {
                                crate::service_tiers::level_charge(
                                    &classes.credentials,
                                    fact,
                                    row,
                                    false,
                                    tier.as_str(),
                                    false,
                                    classes.now_ms.max(0) as u64,
                                )
                                .is_ok()
                                    && crate::service_tiers::runner_supports(
                                        &classes.credentials,
                                        runner,
                                        fact,
                                        row,
                                        tier.as_str(),
                                    )
                            }))
            })
            .map(|row| row.id.as_str())
            .collect();
        let alternatives: BTreeSet<_> = applicable
            .iter()
            .copied()
            .filter(|id| !limited_keys.iter().any(|limited| limited == id))
            .collect();
        if alternatives.is_empty() {
            return Ok(Search::Empty {
                keys_exhausted: !applicable.is_empty(),
            });
        }
        let (mut roster, route_fenced, _) = classes.build_route_roster_with_class(
            &provider,
            &params.model,
            true,
            true,
            super::class_context::RosterPayment::Ordinary,
            false,
        );
        if let Some(roster) = &mut roster.roster {
            for account in &mut roster.accounts {
                account
                    .credentials
                    .retain(|credential| alternatives.contains(credential.credential_id.as_str()));
            }
            roster
                .accounts
                .retain(|account| !account.credentials.is_empty());
        }
        classes.restrict_size(
            &mut roster,
            &provider,
            &params.model,
            params
                .request_input_tokens
                .unwrap_or_else(|| params.initial_input_bytes.div_ceil(4)),
        );
        classes.filter_login_conditions(&mut roster, |_, _| true);
        Ok(
            match super::admission::admit_other_key(
                tx,
                ctx,
                principal,
                &params,
                &provider,
                &roster,
                &route_fenced,
                &hash,
                &fingerprint,
            )
            .map_err(|error| match error {
                crate::routing_v1::accounts::AdmissionError::Store(error) => error,
                _ => {
                    unreachable!("an alternate-key allocation does not enter the spending workflow")
                }
            })? {
                Some(OpReply::Result(answer)) => Search::Grant(answer),
                None => Search::Empty {
                    keys_exhausted: false,
                },
                Some(error) => Search::Unavailable(error),
            },
        )
    }
}
