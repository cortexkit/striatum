use super::{invalid_metadata, Metadata, MEMBER};
use crate::account_selection::admission::{
    check_tier_inputs, pin_conflict, AccountForParams, PinRef,
};
use crate::account_selection::{
    conversation_hash, normalize, store_error, CommandContext, OpReply, RouteStateResult,
};
use crate::account_state::AccountCommand;
use crate::routing_v1::budget::AllocationReply;
use cortexkit_role_routing::errors::{AccountUnservableReason, Refusal};
use striatum_store::AccountAffinityRow;

pub(crate) fn check_before_refusing(
    store: &striatum_store::SqliteRouteStateStore,
    principal: &str,
    params: AccountForParams,
    only_after_expiry: Option<i64>,
) -> Option<OpReply> {
    let principal = principal.to_owned();
    let provider = normalize(&params.provider);
    crate::account_writer::execute(
        store,
        striatum_store::AccountCommandKind::Admit,
        move |tx| {
            if only_after_expiry.is_some_and(|deadline| tx.now_ms() < deadline) {
                return Ok(None);
            }
            // Without a salt the writer has not allocated a conversation yet.
            let hash = tx
                .selection_salt()
                .map(|salt| conversation_hash(salt, &principal, &params.conversation_key))
                .unwrap_or_default();
            let affinity = if hash.is_empty() {
                None
            } else {
                tx.affinity(&principal, &hash, &provider)?
            };
            Ok(plan(tx, &params, &principal, &hash, &provider, affinity.as_ref())?.err())
        },
    )
    .unwrap_or_else(|error| Some(store_error(error)))
}

#[derive(Default)]
pub(in crate::account_selection) struct Renewal {
    pub off_pin: Option<AccountAffinityRow>,
    pub owner: Option<String>,
    pub current_grant_lease_owner: Option<String>,
    pub attached: bool,
    pub extend_start: bool,
    pub keep_decision_binding: bool,
    frozen_terms: Option<Metadata>,
}

impl Renewal {
    pub fn attached_off_pin(pin: AccountAffinityRow, owner: String, extend_start: bool) -> Self {
        Self {
            off_pin: Some(pin),
            owner: Some(owner),
            attached: true,
            extend_start,
            keep_decision_binding: true,
            ..Self::default()
        }
    }

    pub fn constrain(&self, params: &mut AccountForParams) {
        if let Some(terms) = &self.frozen_terms {
            params.service_tier_chosen = Some(terms.chosen_tier);
            params.pool.clone_from(&terms.pool);
        }
    }

    pub fn check_frozen_tier(
        &self,
        params: &AccountForParams,
        ctx: &CommandContext,
        provider: &str,
        now: i64,
    ) -> Result<(), OpReply> {
        let (Some(pin), Some(terms), Some(classes)) =
            (&self.off_pin, &self.frozen_terms, &ctx.classes)
        else {
            return Ok(());
        };
        if terms.chosen_tier.is_standard() {
            return Ok(());
        }
        let tier = terms.chosen_tier.as_str();
        // Use the ordinary credential refusal for a missing or signed-out
        // key rather than treating it as a service-tier change.
        let Some(row) = classes.credentials.listed_credentials().iter().find(|row| {
            row.id == pin.credential_id && row.state == "active" && row.condition.is_none()
        }) else {
            return Ok(());
        };
        check_tier_inputs(params, Some(classes), now, Some(tier))?;
        let registry = classes.runner_registry();
        if classes
            .fact_for(provider, &params.model)
            .is_some_and(|fact| {
                registry.get(&params.caller.runner).is_some_and(|runner| {
                    crate::service_tiers::runner_supports(
                        &classes.credentials,
                        runner,
                        fact,
                        row,
                        tier,
                    ) && crate::service_tiers::level_charge(
                        &classes.credentials,
                        fact,
                        row,
                        false,
                        tier,
                        false,
                        classes.now_ms.max(0) as u64,
                    )
                    .is_ok()
                })
            })
        {
            return Ok(());
        }
        Err(OpReply::refused(Refusal::account_unservable(
            AccountUnservableReason::BoundTierUnavailable,
            vec![pin.credential_id.clone()],
            vec![],
        )))
    }
}

pub(in crate::account_selection) fn plan(
    tx: &AccountCommand<'_>,
    params: &AccountForParams,
    principal: &str,
    conversation: &str,
    provider: &str,
    affinity: Option<&AccountAffinityRow>,
) -> RouteStateResult<Result<Renewal, OpReply>> {
    let (Some(request), Some((pin, generation))) = (&params.media, params.pin_to_renew()) else {
        return Ok(Ok(Renewal::default()));
    };
    let current = affinity.is_some_and(|row| row.pin_id == pin && row.pin_generation == generation);
    let now = tx.now_ms();
    let mut grant = None;
    let mut originals = Vec::new();
    for job in tx.media_jobs_on_pin(pin) {
        let row = &job.row;
        let held = row.state == "reserved" && now < row.admission_valid_until;
        if !(held || row.state == "started")
            || row.principal != principal
            || row.conversation_hash != conversation
            || row.provider != provider
            || row.pin_generation != generation
        {
            continue;
        }
        let reply: serde_json::Value =
            serde_json::from_str(&row.reply_json).map_err(invalid_metadata)?;
        let metadata: Metadata =
            serde_json::from_value(reply[MEMBER].clone()).map_err(invalid_metadata)?;
        if metadata.request.provider != request.provider
            || metadata.request.engine != request.engine
        {
            continue;
        }
        if metadata.provisional_pin.is_some() {
            grant = Some((row, metadata));
        } else if current
            && held
            && row.started_at.is_none()
            && request.kind != super::DecisionKind::Other
            && metadata.request.kind == super::DecisionKind::Media
        {
            originals.push(&row.admission_id);
        }
    }
    let same_decision = params.model_decision_id.as_ref().is_some_and(|decision| {
        grant
            .as_ref()
            .is_some_and(|(_, metadata)| metadata.decision_id.as_ref() == Some(decision))
    });
    let expired = request
        .decision_expires_at
        .is_some_and(|deadline| now >= deadline);
    if expired && !same_decision {
        return Ok(Err(OpReply::refused(Refusal::unknown_decision())));
    }
    if current {
        // A running grant and a new, unstarted job can share the current pin.
        // Both get the lease extension, but the renewal belongs to the job
        // that is still waiting to start, not the already-running grant.
        let current_grant_lease_owner = grant
            .as_ref()
            .filter(|(row, _)| row.state == "started")
            .map(|(row, _)| row.admission_id.clone());
        let owner = match originals.as_slice() {
            [only] => Some((*only).clone()),
            _ => None,
        };
        return Ok(Ok(Renewal {
            attached: owner.is_some(),
            extend_start: owner.is_some(),
            owner,
            current_grant_lease_owner,
            keep_decision_binding: same_decision,
            ..Renewal::default()
        }));
    }
    let Some((row, metadata)) = grant else {
        return Ok(Err(pin_conflict(
            affinity,
            &PinRef {
                id: pin.to_owned(),
                generation,
            },
        )));
    };
    if params.model_decision_id.is_some() && !same_decision {
        return Ok(Err(OpReply::refused(Refusal::unknown_decision())));
    }
    let frozen_pin = metadata
        .provisional_pin
        .as_ref()
        .expect("only a grant owns a separate pin");
    // Let the ordinary renewal evaluator check the credential, but never
    // install this synthetic affinity in place of the conversation's pin.
    let off_pin = AccountAffinityRow {
        principal: principal.to_owned(),
        conversation_hash: conversation.to_owned(),
        provider: provider.to_owned(),
        affinity_model: frozen_pin.affinity_model.clone(),
        pin_id: pin.to_owned(),
        pin_generation: generation,
        account_id: row.account_id.to_string(),
        credential_id: row.credential_id.to_string(),
        credential_binding_revision: 0,
        policy_version: frozen_pin.policy_version,
        initial_demand_bytes: row.request_bytes,
        created_at: row.committed_at,
        last_used_at: row.committed_at,
        expires_at: row.lease_valid_until,
        lease_valid_until: Some(row.lease_valid_until),
    };
    Ok(Ok(Renewal {
        frozen_terms: Some(metadata),
        ..Renewal::attached_off_pin(off_pin, row.admission_id.clone(), row.state == "reserved")
    }))
}
