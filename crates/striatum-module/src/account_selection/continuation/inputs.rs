use super::*;
use striatum_core::accounts::AllowedAccountClass;

/// Versioned allocator inputs frozen with an admission, independent of its wire
/// surface. `version` selects the stored schema; `provider`, `model` and
/// `affinity_model` keep the route and affinity family; `auth_method`,
/// `allowed_account_class` and `subscription` keep authentication and payment
/// boundaries. `service_tier` is the chosen level, not a fresh step-down request.
/// `requested_account` preserves an explicit pin and `candidates` the runner's
/// offered set. `model_decision_id` retains selection provenance. `harness` names
/// the runner from that decision, or the daemon-authenticated route principal for
/// a run admitted without any `route.select` decision, never the request body's
/// caller. `owner_scope` records who
/// owns the run and its project, using the already-loaded selection. The selected
/// harness and workdir remain on the model decision and are preserved by the
/// continuation's decision link, rather than duplicated here. Daemon session and
/// run provenance are not persisted on selections today, so continuation does not
/// check them; its run binding comes from the admission's own `run_id`.
/// `parent_conversation_key` retains placement preference.
/// `initial_input_bytes`, `initial_input_estimated` and `request_input_tokens`
/// retain the demand/size estimate. No token, secret or raw conversation key is
/// stored: routing hashes the supplied key with its private salt and the
/// daemon-authenticated principal, then compares it with the conversation hash stored on the admission.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) struct Inputs {
    version: u32,
    provider: String,
    model: String,
    affinity_model: Option<String>,
    pub(crate) auth_method: String,
    allowed_account_class: AllowedAccountClass,
    subscription: Option<bool>,
    service_tier: Option<cortexkit_role_routing::service_tier::ServiceTier>,
    requested_account: Option<AccountRefParams>,
    candidates: Option<CandidatesParams>,
    model_decision_id: Option<String>,
    harness: String,
    owner_scope: Value,
    // Missing means the admission predates spending attribution. An empty
    // object means its binding supplied neither name.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    spending_attribution: Option<call_log::SpendingAttribution>,
    parent_conversation_key: Option<String>,
    initial_input_bytes: u64,
    initial_input_estimated: bool,
    request_input_tokens: Option<u64>,
}

/// The module that owns an admission made without a routing decision, from
/// the authenticated principal: a runner's own `reserved:<module>`, or the
/// owner module of a head session scope (`session-owner:"reserved:<module>"`).
/// Continue compares it with the module calling, so a session head's own run
/// must name its owner module here, not the session principal.
fn principal_harness(principal: &str) -> String {
    let owner = principal
        .strip_prefix("session-owner:")
        .and_then(|owner| serde_json::from_str::<String>(owner).ok());
    let principal = owner.as_deref().unwrap_or(principal);
    principal
        .strip_prefix("reserved:")
        .unwrap_or(principal)
        .to_owned()
}

impl Inputs {
    pub(in crate::account_selection) fn search_terms(
        &self,
    ) -> Option<super::super::other_key::OpenTerms> {
        use striatum_store::{KeySearchCandidate, KeySearchRestriction};
        (self.version == 1).then_some(())?;
        Some(super::super::other_key::OpenTerms {
            scope: self.spending_attribution.clone()?,
            paid: self.subscription == Some(false)
                && striatum_core::billing::is_api_metered_auth_method(&self.auth_method),
            class: serde_json::to_string(&self.allowed_account_class).ok()?,
            tier: self.service_tier.unwrap_or_default(),
            decision: self.model_decision_id.clone(),
            requested: self
                .requested_account
                .as_ref()
                .map(|requested| KeySearchRestriction {
                    account_id: requested.account_id.clone(),
                    credential_id: requested.credential_id.clone(),
                }),
            candidates: self.candidates.as_ref().map(|view| {
                view.accounts
                    .iter()
                    .map(|pair| KeySearchCandidate {
                        account_id: pair.account_id.clone(),
                        credential_id: pair.credential_id.clone(),
                    })
                    .collect()
            }),
        })
    }

    pub(crate) fn prepare(
        params: &AccountForParams,
        principal: &str,
        classes: Option<&ClassContext>,
        class: AllowedAccountClass,
    ) -> Self {
        let selection = params.decision.binding();
        let subscription = classes.and_then(|classes| {
            classes
                .fact_for(&normalize(&params.provider), &params.model)
                .map(|fact| {
                    classes
                        .request_class(
                            fact,
                            class == AllowedAccountClass::PricedPerTokenOnly,
                            params.decision.project_nonpayable(),
                        )
                        .subscription
                })
        });
        Self {
            version: 1,
            provider: params.provider.clone(),
            model: params.model.clone(),
            affinity_model: params.affinity_model.clone(),
            auth_method: String::new(),
            allowed_account_class: class,
            subscription,
            service_tier: params.service_tier_chosen,
            requested_account: params.requested_account.clone(),
            candidates: params.candidates.clone(),
            model_decision_id: params.model_decision_id.clone(),
            harness: selection
                .map_or_else(|| principal_harness(principal), |s| s.runner_module.clone()),
            owner_scope: json!({
                "owner":selection.map_or(principal, |s| s.principal.as_str()),
                "project_id":selection.and_then(|s|s.project_id.as_deref()),
            }),
            spending_attribution: params
                .call
                .as_ref()
                .map(|call| call.spending_attribution.clone()),
            parent_conversation_key: params.parent_conversation_key.clone(),
            initial_input_bytes: params.initial_input_bytes,
            initial_input_estimated: params.initial_input_estimated,
            request_input_tokens: params.request_input_tokens,
        }
    }

    pub(super) fn body(&self, request: &ContinueRequest, runner: &str) -> Option<Value> {
        if self.version != 1
            || self.harness != runner
            || (self.auth_method.is_empty() && request.exhausted.limit_window != BILLING_EXHAUSTED)
        {
            return None;
        }
        Some(json!({
            "provider":self.provider,"model":self.model,"affinity_model":self.affinity_model,
            "service_tier":self.service_tier,"requested_account":self.requested_account,
            "candidates":self.candidates,"decision_id":self.model_decision_id,
            "parent_conversation_key":self.parent_conversation_key,
            "initial_input_bytes":self.initial_input_bytes,"initial_input_estimated":self.initial_input_estimated,
            "request_input_tokens":self.request_input_tokens,"conversation_key":request.conversation_key,
        }))
    }

    pub(in crate::account_selection) fn payment_class(
        &self,
    ) -> Option<(bool, AllowedAccountClass)> {
        Some((self.subscription?, self.allowed_account_class))
    }

    pub(super) fn route_fact<'a>(
        &self,
        classes: &'a ClassContext,
    ) -> Option<&'a striatum_core::ModelFact> {
        let provider = normalize(&self.provider);
        classes.fact_for(&provider, classes.catalog_spelling(&provider, &self.model))
    }

    pub(super) fn known_pay_per_use(&self, classes: &ClassContext, credential: &str) -> bool {
        if self.auth_method != "apikey" || self.subscription != Some(false) {
            return false;
        }
        let provider = normalize(&self.provider);
        let model = classes.catalog_spelling(&provider, &self.model);
        let route = format!("{provider}/{model}");
        let borrowed = classes.catalog.targets.contains_key(&provider);
        // A retired model or now-inactive credential can be absent from the
        // serving index without changing what the live listing says it pays for.
        !classes.credentials.listed_credentials().iter().any(|row| {
            row.id == credential
                && crate::plan_coverage::row_plan_covered(
                    &classes.config.compiled_routing_policy().subscription,
                    &route,
                    row,
                    borrowed,
                )
        })
    }

    pub(super) fn compatible(
        &self,
        classes: &ClassContext,
        credential: &str,
        restricted: bool,
    ) -> bool {
        if classes.method(credential) != self.auth_method {
            return false;
        }
        if restricted {
            // Restricted placement checks the exact login's plan and allowance.
            // The old route-wide payment class may describe a metered fallback.
            return true;
        }
        // An admission made by an older version keeps the name its runner sent.
        let Some(fact) = self.route_fact(classes) else {
            return false;
        };
        let entry = classes.serving_index.fact(
            &classes.config,
            &classes.credentials,
            fact,
            &classes.catalog.auth,
            &classes.catalog.targets,
        );
        entry.selection.iter().any(|row| {
            classes.credentials.listed_credentials()[row.index].id == credential
                && self
                    .subscription
                    .is_some_and(|subscription| row.covered == subscription)
                && (self.allowed_account_class != AllowedAccountClass::PricedPerTokenOnly
                    || row.metered)
        })
    }
}

pub(crate) struct ContinuationOrigin {
    pub(super) admitted: Option<AccountAdmissionRow>,
    has_decision: bool,
    context: serde_json::Result<Option<Value>>,
}

impl ContinuationOrigin {
    pub(crate) fn read(
        store: &SqliteRouteStateStore,
        principal: &str,
        admission: &str,
        now_ms: i64,
        include_closed: bool,
    ) -> Result<Self, Refusal> {
        let mut admitted =
            crate::account_state::open_preflight_admission(store, principal, admission, now_ms)
                .map_err(unavailable)?;
        // A saved billing answer can still replay after its admission closes.
        if admitted.is_none() && include_closed {
            admitted = crate::account_state::closed_admission(store, principal, admission)
                .map_err(unavailable)?
                .map(|closed| closed.row);
        }
        let decision = admitted
            .as_ref()
            .map(|row| store.account_decision(&row.decision_id))
            .transpose()
            .map_err(unavailable)?
            .flatten();
        if let Some((admission, decision)) = admitted.as_ref().zip(decision.as_ref()) {
            cost::validate_recorded_fact(&decision.decision_json, &admission.pin_id)
                .map_err(unavailable)?;
        }
        Ok(Self {
            admitted,
            has_decision: decision.is_some(),
            context: decision
                .and_then(|decision| decision.context_json)
                .map(|context| serde_json::from_str(&context))
                .transpose(),
        })
    }

    pub(crate) fn billing_refusal(&self, call: &call_log::AccountCall) -> Option<Value> {
        let recorded = self
            .context
            .as_ref()
            .ok()
            .and_then(Option::as_ref)
            .and_then(|context| context.get("continuation_input"))
            .and_then(|input| input.get("spending_attribution"))
            .and_then(|attribution| call_log::SpendingAttribution::deserialize(attribution).ok());
        // Without matching attribution the caller has no proof this key was
        // admitted for their use. Give the same refusal as for a non-payable key.
        (recorded.as_ref() != Some(&call.spending_attribution))
            .then(|| json!(unknown_pay_per_use()))
    }
}

/// What the run was admitted with. `bound` says that the run has a selection,
/// which keeps what a move must respect. Without one only the admission's
/// account decision has it, and that is history: once it was pruned, the run is
/// unknown and its runner selects again.
pub(super) fn original(
    request: &ContinueRequest,
    principal: &str,
    runner: &str,
    bound: bool,
    origin: ContinuationOrigin,
    ctx: &Ctx<'_>,
) -> Result<(Option<Value>, Option<Inputs>), Refusal> {
    if !origin.has_decision && !bound {
        return Ok((None, None));
    }
    let Ok(context) = origin.context else {
        return Ok((Some(Value::Null), None));
    };
    let snapshot = context.and_then(|context| context.get("continuation_input").cloned());
    if let Some(mut snapshot) = snapshot {
        if request.exhausted.limit_window == BILLING_EXHAUSTED {
            if let Some(fields) = snapshot.as_object_mut() {
                // A missing authentication method is not proof of pay-per-use.
                // Keep the remaining inputs readable to check the run first.
                if fields.get("auth_method").is_none_or(Value::is_null) {
                    fields.insert("auth_method".into(), json!(""));
                }
            }
        }
        let input = serde_json::from_value::<Inputs>(snapshot).ok();
        let body = input.as_ref().and_then(|input| input.body(request, runner));
        return Ok((
            if input.is_none() {
                Some(Value::Null)
            } else {
                body
            },
            input,
        ));
    }
    let body = ctx
        .store
        .v1_admission(principal, &request.admission_id)
        .map_err(unavailable)?
        .as_ref()
        .and_then(crate::routing_v1::accounts::granted_admission_body);
    Ok((body, None))
}
