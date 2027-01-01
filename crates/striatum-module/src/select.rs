//! Route and panel selection, including policy inputs and decision provenance.

use super::*;
#[cfg(test)]
use crate::account_selection::class_context::LaunchRefusal;
use crate::storage_answers::StoreFailure;
use striatum_core::quota::PurchasedCredit;

/// One refresh snapshot supplies both profiles and provider reporting metadata.
pub(crate) struct TaskProfileLookup {
    pub(crate) profiles: striatum_core::model_router::RouteTaskProfiles,
    pub(crate) providers_without_cache_write_reports: HashSet<String>,
}

/// Look up a shortlist directly for the refresh tests.
#[cfg(test)]
pub(crate) fn task_profiles_for(
    workload: &str,
    iq: f64,
    shortlist: &[ModelFact],
) -> TaskProfileLookup {
    let snapshot = task_profile_refresh::cache().snapshot();
    TaskProfileLookup {
        profiles: snapshot.lookup_facts(workload, iq, shortlist),
        providers_without_cache_write_reports: snapshot
            .providers_without_cache_write_reports
            .clone(),
    }
}

/// Metadata used to build a decision audit row, not a route.select wire body.
#[derive(Debug, Default, Deserialize)]
#[serde(default, rename_all = "camelCase")]
pub(super) struct SelectParams {
    pub(super) consumer: Option<select_policy::Consumer>,
    #[serde(
        rename = "allowed_providers",
        alias = "allowedProviders",
        deserialize_with = "select_policy::deserialize_allowed_providers"
    )]
    pub(super) allowed_providers: Option<Vec<String>>,
    pub(super) task_id: Option<String>,
    #[serde(alias = "parentSessionID")]
    pub(super) parent_session_id: Option<String>,
    #[serde(skip)]
    pub(super) scope: Option<DecisionScope>,
    pub(super) harness: Option<String>,
    #[serde(alias = "project_root")]
    pub(super) project_root: Option<String>,
    #[serde(rename = "sendID")]
    pub(super) send_id: Option<String>,
}

impl SelectParams {
    /// The params of a selection that carries none of the older request's
    /// audit members (task, session, harness, project root, send id): what a
    /// `routing/v1` decision records them as.
    pub(super) fn for_record() -> Self {
        Self::default()
    }
}

/// Host auth facts come only from the request. Non-host selection classifies
/// each serving credential directly from the vault in the shared candidate pass.
pub(super) fn provider_auth_types(
    raw: Option<&HashMap<String, String>>,
) -> HashMap<String, String> {
    raw.cloned().unwrap_or_default()
}

/// Record the sole policy source with each decision so explanations remain tied
/// to the exact routing-owned document used for selection.
pub(super) fn policy_sources_line(operator: &ModelRoutingPolicyInput) -> String {
    format!(
        "policy sources: operator {} ({} exclude entries)",
        config_overrides::operator_policy_revision(operator),
        operator.exclude.len(),
    )
}

pub(super) struct PreparedSelectionInputs {
    pub(super) catalog_snapshot: Arc<striatum_store::CatalogFactsSnapshot>,
    pub(super) now: f64,
    pub(super) facts: Vec<ModelFact>,
    pub(super) snapshot: ModelRouteStateSnapshot,
    pub(super) quota_signal_json: String,
}

#[derive(Clone)]
pub(super) struct DecisionProvenance {
    pub(super) quota_signal_json: String,
    pub(super) policy_revision: String,
    pub(super) anchor_version: u32,
}

impl DecisionProvenance {
    /// Account eligibility is resolved after the shared quota cache. Persist the
    /// request-local walls too, rather than logging the pre-eligibility view.
    pub(super) fn with_account_snapshot(&self, snapshot: &ModelRouteStateSnapshot) -> Self {
        let mut result = self.clone();
        if let Ok(mut signal) = serde_json::from_str::<serde_json::Value>(&result.quota_signal_json)
        {
            signal["signals"] = json!(quota_signals(snapshot));
            result.quota_signal_json = signal.to_string();
        }
        result
    }
}

fn quota_signals(snapshot: &ModelRouteStateSnapshot) -> Vec<serde_json::Value> {
    let significant = |state: &striatum_core::RouteRuntimeState| {
        state.quota_pressure.is_some() || state.quota_exhausted_until.is_some()
    };
    let mut signals: Vec<_> = snapshot
        .by_capacity
        .iter()
        .filter(|(_, state)| significant(state))
        .map(|(capacity, state)| (capacity.legacy_capacity_key(), Some(capacity), state))
        .chain(
            snapshot
                .legacy_capacities
                .iter()
                .filter(|(_, state)| significant(state))
                .map(|(key, state)| (key.clone(), None, state)),
        )
        .collect();
    signals.sort_by(|(left, a, _), (right, b, _)| match (a, b) {
        (Some(a), Some(b)) => striatum_core::model_identity::compare_legacy_capacity_keys(a, b),
        _ => left.cmp(right),
    });
    signals
        .into_iter()
        .map(|(capacity_key, _, state)| {
            json!({
                "capacityKey": capacity_key,
                "pressure": state.quota_pressure,
                "windowModel": state.quota_window_model,
                "exhaustedUntil": state.quota_exhausted_until,
            })
        })
        .collect()
}

/// The cache facts a decision's quota signal summary is built from.
pub(super) struct QuotaSignalView<'a> {
    pub(super) windows: &'a [ProviderUsage],
    pub(super) available: bool,
    pub(super) refreshed_at_ms: u64,
    pub(super) retained_degraded_count: usize,
    pub(super) last_error: Option<&'a str>,
    pub(super) restored_from_ms: Option<u64>,
    /// The snapshot's age when it is past the staleness bound; its windows
    /// were then NOT merged into the snapshot the scorer read.
    pub(super) stale_age_ms: Option<u64>,
}

/// Summarize the cached overlay that the scorer consumed without serializing the
/// full quota response. A no-signal marker is explicit so it cannot be confused
/// with old rows written before the provenance columns existed.
pub(super) fn quota_signal_json(
    snapshot: &ModelRouteStateSnapshot,
    view: &QuotaSignalView<'_>,
) -> String {
    let QuotaSignalView {
        windows,
        available,
        refreshed_at_ms,
        retained_degraded_count,
        last_error,
        restored_from_ms,
        stale_age_ms,
    } = *view;
    let signals = quota_signals(snapshot);

    let healthy_provider_count = windows.iter().filter(|window| window.is_healthy()).count();
    let mut summary = if let Some(age_ms) = stale_age_ms.filter(|_| healthy_provider_count > 0) {
        // The cached readings were too old to steer this decision: say so, with
        // their age, rather than recording them as the signal that was used.
        json!({
            "state": "stale",
            "reason": stale_quota_note(age_ms, None),
            "available": available,
            "refreshedAtMs": refreshed_at_ms,
            "ageMs": age_ms,
            "staleAfterMs": QUOTA_STALE_AFTER_MS,
            "lastError": last_error,
            "healthyProviderCount": healthy_provider_count,
            "signals": signals,
        })
    } else if healthy_provider_count == 0 {
        let reason = if windows.is_empty() {
            "quota signal: none (no cached readings)"
        } else if last_error.is_some() {
            "quota signal: none (refresh unavailable)"
        } else {
            "quota signal: none (no usable readings)"
        };
        json!({
            "state": "none",
            "reason": reason,
            "available": available,
            "refreshedAtMs": refreshed_at_ms,
            "lastError": last_error,
        })
    } else {
        json!({
            "state": "present",
            "available": available,
            "refreshedAtMs": refreshed_at_ms,
            "healthyProviderCount": healthy_provider_count,
            "retainedDegradedCount": retained_degraded_count,
            "signals": signals,
        })
    };
    // A decision made on windows restored from before a restart says so, with the
    // time that snapshot was accepted; rows made on this process's own polls keep
    // the shape they always had.
    if let (Some(restored_from_ms), Some(object)) = (restored_from_ms, summary.as_object_mut()) {
        object.insert("restoredFromMs".into(), json!(restored_from_ms));
    }
    serde_json::to_string(&summary).unwrap_or_else(|_| {
        r#"{"state":"none","reason":"quota signal: serialization failed"}"#.to_string()
    })
}

/// Read one consistent store/cache view for every selection operation. Quota
/// windows are cloned before merging so no handler holds the cache lock while
/// recording or writing its response. `pricing` is the selection's own routing
/// configuration's multipliers and keep-free reserves: facts and subscription
/// pools are both read against it, so a configuration published mid-selection
/// cannot price or reserve some candidates differently from others.
pub(super) fn merge_live_quota_overlay(
    snapshot: &mut ModelRouteStateSnapshot,
    windows: &[ProviderUsage],
    facts: &[ModelFact],
    config: &config_overrides::LiveConfig,
    purchased_credit: impl Fn(&ProviderUsage, &str) -> PurchasedCredit,
) {
    striatum_core::quota::merge_quota_overlay_with_weekly_reserve(
        snapshot,
        windows,
        facts,
        config.quota_model_pools_ref(),
        |provider| config.allocator_policy_ref(provider).reserve_seven_day,
        purchased_credit,
    );
}

pub(super) fn provider_of(capacity: &str) -> &str {
    capacity
        .split_once('/')
        .map_or(capacity, |(provider, _)| provider)
}

/// Media jobs aren't checked against the spending limit when their account is
/// chosen, so bought credit doesn't open a key for them.
fn media_purchased_credit(
    config: &config_overrides::LiveConfig,
    capacity: &str,
) -> PurchasedCredit {
    if config.limits_purchased_credit(provider_of(capacity)) {
        PurchasedCredit::Withhold
    } else {
        PurchasedCredit::Ignore
    }
}

pub(super) fn prepare_selection_inputs(
    quota_cache: &SharedQuotaCache,
    store: &SharedStore,
    config: &config_overrides::LiveConfig,
    sweep: Option<&account_selection::Sweep>,
    engines: &crate::routing_v1::consumers::MediaRoutes,
) -> Result<PreparedSelectionInputs, StoreFailure> {
    let now = now_ms() as f64;
    let pricing = config.pricing();
    let (catalog_snapshot, facts) = store
        .get_facts_with_observed_speed_and_generation(now, pricing)
        .map_err(|error| {
            StoreFailure::from(error).within("reading facts from route-state store")
        })?;
    let mut snapshot = match sweep {
        Some(sweep) => sweep.route_snapshot(now),
        None => crate::account_state::published(store, now as i64)
            .and_then(|blocks| blocks.route_state_snapshot(now)),
    }
    .map_err(|error| StoreFailure::from(error).within("building route-state snapshot"))?;
    // Retain cached windows through a transient quota outage: dropping
    // last-known pressure the moment one refresh fails would make every blip
    // look optimistically free. Past the staleness bound, though, the windows
    // are no longer evidence of current quota (resets get spent, windows roll
    // over), so they are not merged at all and every provider is quota-unknown:
    // neutral pressure, no quota wall. A provider that really is exhausted
    // still answers its next request with a 429, and that writes a hard
    // cooldown into route state, which this does not touch.
    let (
        quota_windows,
        quota_available,
        quota_refreshed_at_ms,
        retained_degraded_count,
        quota_last_error,
        quota_restored_from_ms,
    ) = match quota_cache.lock() {
        Ok(guard) => (
            (!guard.windows.is_empty()).then(|| guard.windows.clone()),
            guard.available,
            guard.refreshed_at_ms,
            guard.retained_degraded_since_ms.len(),
            guard.last_error.clone(),
            guard.restored_from_ms,
        ),
        Err(_) => (None, false, 0, 0, Some("cache poisoned".into()), None),
    };
    let stale_age_ms = quota_windows
        .as_ref()
        .and_then(|_| stale_quota_age_ms(quota_refreshed_at_ms, now as u64));
    if let Some(windows) = quota_windows.as_ref().filter(|_| stale_age_ms.is_none()) {
        merge_live_quota_overlay(&mut snapshot, windows, &facts, config, |_, capacity| {
            media_purchased_credit(config, capacity)
        });
    }
    subscription_economics::overlay(&mut snapshot, &facts, now as i64, pricing);
    // Engine selection and discovery do not use chat pricing. Bind legacy
    // restrictions before either path narrows the facts to one kind or pin.
    striatum_core::model_router::resolve_legacy_route_ids(
        &mut snapshot,
        facts
            .iter()
            .map(striatum_core::ModelFact::route_id)
            .chain(engines.route_ids()),
    );
    let quota_signal_json = quota_signal_json(
        &snapshot,
        &QuotaSignalView {
            windows: quota_windows.as_deref().unwrap_or_default(),
            available: quota_available,
            refreshed_at_ms: quota_refreshed_at_ms,
            retained_degraded_count,
            last_error: quota_last_error.as_deref(),
            restored_from_ms: quota_restored_from_ms,
            stale_age_ms,
        },
    );
    Ok(PreparedSelectionInputs {
        catalog_snapshot,
        now,
        facts,
        snapshot,
        quota_signal_json,
    })
}

/// The configuration documents one selection reads, resolved once for it.
pub(super) struct SelectionPolicySources<'a> {
    pub(super) live_config: &'a config_overrides::LiveConfig,
    pub(super) operator_config: &'a Arc<config_overrides::LiveConfig>,
    pub(super) operator_config_path: &'a Path,
    /// Each provider with no catalog rows that resolved to a catalog provider
    /// through its credentials' `serves` vendor
    /// ([`BrocaCredentials::catalog_targets`]), read once for the selection.
    pub(super) catalog_targets: &'a std::collections::BTreeMap<String, String>,
}

/// What pricing a selection's inputs yields besides the priced facts and the
/// fenced snapshot.
pub(super) struct PricedSelection {
    pub(super) routing_config: striatum_core::RoutingConfig,
    pub(super) provenance: DecisionProvenance,
    /// Empty input for legacy candidate selection: account choice supplies
    /// all credential eligibility decisions.
    pub(super) entitlement_fences:
        Vec<striatum_core::route_state_store::CredentialEntitlementFence>,
    /// Providers known to publish a subscription plan. Host-only payment
    /// admission uses this list when it has no vault account class.
    /// `None` means the plan listing is not known yet.
    pub(super) subscription_plan_providers: Option<HashSet<String>>,
    pub(super) classes: Option<account_selection::ClassContext>,
}

impl PricedSelection {
    /// A copy for another evaluation that starts from the same inputs.
    pub(super) fn for_equal_evaluation(&self) -> Self {
        Self {
            routing_config: self.routing_config.clone(),
            provenance: self.provenance.clone(),
            entitlement_fences: self.entitlement_fences.clone(),
            subscription_plan_providers: self.subscription_plan_providers.clone(),
            classes: self
                .classes
                .as_ref()
                .map(account_selection::ClassContext::clone_with_indexes),
        }
    }
}

/// Test shorthand for [`price_selection_inputs_for_sweep`]: reads a fresh
/// catalog snapshot and reserves probes, as a live selection does.
#[cfg(test)]
pub(super) fn price_selection_inputs(
    facts: &mut Vec<ModelFact>,
    quota_signal_json: String,
    sources: &SelectionPolicySources<'_>,
    store: &SharedStore,
    broca_credentials: &SharedBrocaCredentials,
    credentialed: bool,
    priced_per_token: bool,
) -> Result<PricedSelection, ModuleError> {
    let catalog_snapshot = store
        .get_selection_catalog()
        .map_err(|error| ModuleError::Store(error.into()))?;
    price_selection_inputs_for_sweep(
        facts,
        &mut ModelRouteStateSnapshot::default(),
        quota_signal_json,
        sources,
        &catalog_snapshot,
        store,
        broca_credentials,
        credentialed,
        priced_per_token,
        true,
        None,
    )
}

/// Apply one selection's configuration to the facts and snapshot that
/// [`prepare_selection_inputs`] read: the live overlays, the rows borrowed by
/// providers with no catalog rows, the rates each credential kind is billed at
/// (Fusiform's `BillingPlane` rows), the
/// credential entitlement fences. Every route selection runs this same sequence, so a
/// route fenced for one caller's selection is fenced for every other.
///
/// `catalog_snapshot` is the catalog view the facts were read from, so the
/// accounts are judged by that same view. The facts differ from its rows only in
/// speed, class, price and withdrawal, which no account question reads.
/// Evaluations pass private sweep accounts and `reserve_probes: false`:
/// they never claim a credential's next retry after a provider refusal.
#[allow(clippy::too_many_arguments)]
pub(super) fn price_selection_inputs_for_sweep(
    facts: &mut Vec<ModelFact>,
    snapshot: &mut ModelRouteStateSnapshot,
    quota_signal_json: String,
    sources: &SelectionPolicySources<'_>,
    catalog_snapshot: &striatum_store::CatalogFactsSnapshot,
    store: &SharedStore,
    broca_credentials: &SharedBrocaCredentials,
    credentialed: bool,
    priced_per_token: bool,
    reserve_probes: bool,
    sweep: Option<&account_selection::Sweep>,
) -> Result<PricedSelection, ModuleError> {
    let mut classes = if credentialed {
        Some(
            account_selection::ClassContext::read_for_sweep(
                store,
                broca_credentials,
                Arc::clone(sources.operator_config),
                ACCOUNT_QUOTA.get(),
                catalog_snapshot,
                now_ms() as i64,
                sweep,
            )
            .map_err(ModuleError::Store)?,
        )
    } else {
        None
    };
    if let Some(classes) = classes.as_mut().filter(|_| reserve_probes) {
        classes
            .reserve_selection_probes(store, broca_credentials)
            .map_err(ModuleError::Store)?;
    }
    let outcome = sources.live_config.apply(facts);
    let provenance = DecisionProvenance {
        quota_signal_json,
        policy_revision: outcome.policy_revision,
        anchor_version: outcome
            .routing_config
            .overqualification
            .mode
            .anchor_version(),
    };
    // Borrowed rows are added after the live overlays so they carry the target's
    // current quality data, and before pricing so they get their own plane.
    striatum_core::score_alias::append_alias_rows(facts, sources.catalog_targets);
    striatum_core::model_router::resolve_legacy_route_states(snapshot, facts);
    // Apply each report to the exact route, after aliases borrow catalog facts.
    if let Some(sweep) = sweep {
        sweep.initial.blocks.overlay_model_retirements(facts);
    } else {
        crate::account_state::published(store, now_ms() as i64)
            .map_err(|error| ModuleError::Store(error.into()))?
            .overlay_model_retirements(facts);
    }
    facts.retain(|fact| fact.mode_of.is_none());
    let subscription_plan_providers = if let Ok(credentials) = broca_credentials.lock() {
        credentials.price_facts(facts, sources.live_config.pricing());
        credentials.subscription_plan_providers()
    } else {
        None
    };
    if let Some(classes) = &classes {
        for fact in facts.iter_mut() {
            let class = classes.class(fact, priced_per_token);
            if let Some(method) = class
                .rows
                .first()
                .and_then(|row| row.auth_method.as_deref())
            {
                classes
                    .credentials
                    .price_for_method(fact, method, sources.live_config.pricing());
            }
        }
    }
    sources.live_config.apply(facts);
    // A consumer priced per token is never priced as if a subscription
    // subsidised it. Only the consumer flag authorizes that payment class.
    if priced_per_token {
        for fact in facts.iter_mut() {
            fact.subscription_multiplier = None;
        }
    }
    // Eligibility is resolved by account choice; selection never reads the
    // credential-refusal table as an independent route-level restriction.
    let entitlement_fences = Vec::new();
    Ok(PricedSelection {
        routing_config: outcome.routing_config,
        provenance,
        entitlement_fences,
        subscription_plan_providers,
        classes,
    })
}

/// Serve retained legacy panel/account and operator operations. The public
/// frame dispatcher sends every route.select request to routing_v1 instead.
pub(super) async fn handle_legacy_request(
    mut frame: Frame,
    route_epoch: u32,
    request: &serde_json::Value,
    caller: &routing_v1::Caller,
    writer: &mpsc::Sender<Frame>,
    deps: &routing_v1::Deps<'_>,
    decision: &account_selection::RequestDecision,
) -> Result<(), ModuleError> {
    let (store, broca_credentials) = (deps.store, deps.broca_credentials);
    let channel = frame.header.channel;
    frame.header.epoch = route_epoch;
    let epoch = route_epoch;
    let corr = frame.header.corr;
    let ver = frame.header.ver;

    // Decode the method first: an unknown method must report `unknown_method` even
    // when params are absent/malformed (the params are method-specific).
    let envelope: MethodEnvelope = match serde_json::from_slice(&frame.body) {
        Ok(e) => e,
        Err(e) => {
            return send_route_error(
                writer,
                ver,
                channel,
                epoch,
                corr,
                "invalid_request",
                &format!("route request body has no decodable method: {e}"),
            )
            .await;
        }
    };

    if !handles(&envelope.method) {
        return send_route_error(
            writer,
            ver,
            channel,
            epoch,
            corr,
            "unknown_method",
            &format!("unknown method '{}'", envelope.method),
        )
        .await;
    }
    if envelope.method == ROUTE_CATALOG_TARGETS_OP {
        return crate::catalog_targets::serve(frame, writer, broca_credentials).await;
    }
    if envelope.method == ROUTE_HEAD_CHOICES_OP {
        return crate::head_choices::serve(
            frame,
            writer,
            store,
            deps.settings.config(),
            broca_credentials,
        )
        .await;
    }

    if account_selection::handles(&envelope.method) {
        let mut reply = Box::pin(answer_account_request(
            &envelope.method,
            &frame.body,
            request,
            caller,
            deps,
            decision,
        ))
        .await;
        // A seat key stays inside routing; send the vault's own account id.
        if let Ok(credentials) = broca_credentials.lock() {
            match &mut reply {
                account_selection::OpReply::Result(value)
                | account_selection::OpReply::Error {
                    detail: Some(value),
                    ..
                } => credentials.seat_accounts.to_wire(value),
                _ => {}
            }
        }
        if envelope.method == account_selection::ACCOUNT_FOR_OP
            && request["params"].get("caller").is_some()
        {
            if let account_selection::OpReply::Error {
                code,
                message,
                detail,
            } = reply
            {
                let refusal = routing_v1::accounts::caller_bearing_refusal(&code, message, detail);
                return send_route_error_body(
                    writer,
                    ver,
                    channel,
                    epoch,
                    corr,
                    routing_v1::refusal_body(refusal),
                )
                .await;
            }
        }
        return send_account_reply(writer, ver, channel, epoch, corr, reply).await;
    }

    if envelope.method == ROUTE_SET_DECISION_OUTCOME_OP {
        return handle_set_decision_outcome(
            frame,
            writer,
            store,
            deps.settings.config(),
            broca_credentials,
        )
        .await;
    }
    if envelope.method == ROUTE_RECORD_USAGE_OP {
        return handle_record_usage(frame, writer, store).await;
    }
    if envelope.method == ROUTE_RECORD_COOLDOWN_OP {
        return handle_record_cooldown(
            frame,
            writer,
            store,
            broca_credentials,
            deps.settings.config(),
        )
        .await;
    }
    if envelope.method == ROUTE_CLEAR_COOLDOWN_OP {
        return handle_clear_cooldown(frame, writer, store).await;
    }
    if envelope.method == ROUTE_CLEAR_CREDENTIAL_FENCES_OP {
        return handle_clear_credential_fences(frame, writer, store, broca_credentials).await;
    }
    if envelope.method == ROUTE_EXPLAIN_OP {
        return handle_route_explain(frame, writer, store, deps.settings.path()).await;
    }
    if envelope.method == diagnostics_findings::OP {
        return diagnostics_findings::handle(
            frame,
            request,
            caller,
            writer,
            store,
            deps.settings.config(),
            broca_credentials,
        )
        .await;
    }
    send_route_error(
        writer,
        ver,
        channel,
        epoch,
        corr,
        "unknown_method",
        &format!("unknown method '{}'", envelope.method),
    )
    .await
}

/// Answer an account operation in its older shape, in which the request names its
/// caller itself (`params.caller`). An admission starts again
/// once when the settings are replaced while its spending answer is awaited.
async fn answer_account_request(
    method: &str,
    body: &[u8],
    request: &serde_json::Value,
    caller: &routing_v1::Caller,
    deps: &routing_v1::Deps<'_>,
    decision: &account_selection::RequestDecision,
) -> account_selection::OpReply {
    use routing_v1::{
        budget::{Attempt, Budget, Question, Surface},
        resolved_limits::CallerBearingLimits,
    };
    let principal = &caller.principal;
    let params = &request["params"];
    if method != account_selection::ACCOUNT_FOR_OP {
        let mut reply = answer_legacy_account(
            method,
            body,
            params,
            principal,
            deps.store,
            deps.broca_credentials,
            deps.settings.config(),
            None,
            None,
            None,
            decision,
            None,
        );
        routing_v1::accounts::cleanup_legacy_budget(method, params, caller, deps, &mut reply).await;
        return reply;
    }
    let log_params = params;
    let (params, echoed) = routing_v1::spending_choice::separate(params);
    let media_provider = caller
        .attested_module()
        .is_some_and(routing_v1::consumers::is_media_provider);
    if media_provider && echoed.is_some() {
        return account_selection::OpReply::typed(
            "invalid_request",
            "Media providers do not use routing spending choices",
            json!({"field": "choice"}),
        );
    }
    let choice = match routing_v1::spending_choice::parse(echoed, caller) {
        Ok(choice) => choice,
        Err(refusal) => {
            return <account_selection::OpReply as routing_v1::budget::AllocationReply>::refused(
                refusal,
            )
        }
    };
    let clean_body;
    let body = if choice.is_some() {
        // The legacy handler decodes the body again. Its parser and its logs
        // must see the same request, without the `choice` field.
        clean_body = serde_json::to_vec(&json!({"method": method, "params": params.as_ref()}))
            .expect("a JSON request can be serialized");
        clean_body.as_slice()
    } else {
        body
    };
    let params = params.as_ref();
    let budget = (!media_provider && routing_v1::budget::asks_before_answering(params))
        .then(|| {
            if choice.is_some() {
                Budget::for_choice(deps.broca_credentials, deps.store)
            } else {
                Budget::for_account(deps.broca_credentials, deps.store)
            }
        })
        .flatten()
        .zip(params["admission_id"].as_str());
    let mut settings = deps.settings.clone();
    let mut reached = None;
    loop {
        let call = {
            let credentials = deps.broca_credentials.lock().ok();
            account_selection::call_log::AccountCall::legacy(
                params,
                principal,
                Some(settings.config()),
                credentials.as_deref(),
                decision,
            )
            .with_spending_attribution(caller)
        };
        let limits =
            CallerBearingLimits::new(Arc::clone(settings.config()), settings.path(), caller).await;
        let answer = |current: &crate::request_settings::RequestSettings, pass| {
            // A spending grant may commit under newer settings than its question.
            let reloaded = (!Arc::ptr_eq(current.config(), settings.config()))
                .then(|| limits.under(current.config()));
            answer_legacy_account(
                method,
                body,
                params,
                principal,
                deps.store,
                deps.broca_credentials,
                current.config(),
                Some(call.clone()),
                pass,
                Some(reloaded.as_ref().unwrap_or(&limits)),
                decision,
                choice.as_ref(),
            )
        };
        let attempt = match &budget {
            Some(((budget, connected), id)) => {
                let question = Question {
                    renewal: params["mode"] == "renew",
                    connected: *connected,
                    store: deps.store,
                    credentials: deps.broca_credentials,
                    surface: Surface::CallerBearing,
                    original: (principal.to_owned(), (*id).to_owned()),
                    selection: None,
                    on_pin: matches!(params["mode"].as_str(), Some("renew" | "reassign")),
                    continuation_question: None,
                    params,
                    caller,
                    card: routing_v1::accounts::requested_card(params),
                    settings: &settings,
                    choice: choice.as_ref(),
                };
                budget
                    .admit(question, reached.take(), |settings, pass| {
                        answer(settings, Some(pass))
                    })
                    .await
            }
            None => Attempt::Answered(answer(&settings, None)),
        };
        match attempt {
            Attempt::Answered(reply) => {
                call.finish();
                let log = deps
                    .broca_credentials
                    .lock()
                    .ok()
                    .map(|creds| creds.account_call_log.clone());
                call.log_legacy(log_params, log.as_deref(), &reply);
                return reply;
            }
            Attempt::SettingsChanged {
                settings: replaced,
                verdict,
            } => {
                settings = replaced;
                reached = Some(verdict);
            }
        }
    }
}

/// The Broca launch target for a selected route: the plain translation for an
/// ordinary provider. For a key-pool provider (one with no catalog rows that
/// resolved through its credentials' `serves` vendor) it leases a key for
/// `session` from the pool and returns the target that pins it, with the grant;
/// a pool that cannot be resolved or has no admissible key refuses by name.
#[cfg(test)]
pub(crate) fn runner_for_route(
    catalog_targets: &std::collections::BTreeMap<String, String>,
    credentials: &SharedBrocaCredentials,
    store: &SqliteRouteStateStore,
    session: &str,
    provider: &str,
    model: &str,
    variant: Option<&str>,
    classes: Option<&account_selection::ClassContext>,
    priced_per_token: bool,
    owner: Option<&str>,
) -> Result<
    (
        striatum_core::runner::RunnerModel,
        Option<key_pool::PoolGrant>,
    ),
    LaunchRefusal,
> {
    if !key_pool::is_pool_provider(catalog_targets, provider) {
        if let Some(classes) = classes {
            // The claim answers whether the launch must pin its credential,
            // decided on the state it claimed on, not on the selection's
            // older read. A credential id that does not parse as a pin
            // (`method:provider[:account]`) keeps the plain target, as before.
            let pin = classes.claim_launch_credential(
                store,
                provider,
                model,
                priced_per_token,
                true,
                owner,
            )?;
            if let Some(runner) =
                pin.and_then(|id| striatum_core::runner::RunnerModel::pinned(&id, model, variant))
            {
                return Ok((runner, None));
            }
        }
        return Ok((
            striatum_core::runner::RunnerModel::broca(provider, model, variant),
            None,
        ));
    }
    let grant = key_pool::acquire(
        &key_pool::PoolCtx {
            config: classes.map(|classes| classes.fence_config()),
            store,
            credentials,
            catalog_targets,
            now_ms: now_ms() as i64,
        },
        provider,
        model,
        variant,
        session,
    )
    .map_err(|refusal| LaunchRefusal::Refused {
        code: refusal.code,
        message: refusal.message,
    })?;
    if let Some(owner) = owner {
        store
            .bind_fence_probe_owner(&grant.lease_id, owner)
            .map_err(LaunchRefusal::store)?;
    }
    Ok((grant.runner.clone(), Some(grant)))
}

/// A runner's name as prose capitalizes it: `broca` reads as `Broca`.
#[cfg(test)]
fn runner_title(runner: &str) -> String {
    let mut chars = runner.chars();
    chars
        .next()
        .map(|first| first.to_uppercase().chain(chars).collect())
        .unwrap_or_default()
}

/// Read the cached metadata only; selection never waits on the vault.
#[cfg(test)]
fn broca_served_routes(
    facts: &[ModelFact],
    broca_credentials: &SharedBrocaCredentials,
) -> (Vec<String>, Option<String>) {
    broca_credentials
        .lock()
        .map(|credentials| credentials.served_routes(facts, now_ms()))
        .unwrap_or_else(|_| BrocaCredentials::default().served_routes(facts, now_ms()))
}

/// A substrate's served routes and the provenance of that availability list.
#[cfg(test)]
pub(super) struct SelectAvailability {
    pub(super) models: Vec<String>,
    pub(super) note: Option<String>,
}

#[cfg(test)]
impl SelectAvailability {
    fn host(models: Vec<String>) -> Self {
        Self { models, note: None }
    }
}

/// Test probe for caller-list versus Broca-served availability.
#[cfg(test)]
pub(super) fn select_availability(
    requested_substrate: Option<&str>,
    host_available_models: Vec<String>,
    facts: &[ModelFact],
    broca_credentials: &SharedBrocaCredentials,
) -> SelectAvailability {
    if requested_substrate.map(str::trim) != Some(legacy_wire::BROCA) {
        return SelectAvailability::host(host_available_models);
    }
    let (models, fallback) = broca_served_routes(facts, broca_credentials);
    let note = match fallback {
        Some(reason) => format!("availability unknown: {reason}; routed over all {} served catalog routes", models.len()),
        None => format!(
            "availability: {runner} ({} served catalog routes on providers {} holds a credential for)",
            models.len(),
            runner_title(legacy_wire::BROCA),
            runner = legacy_wire::BROCA,
        ),
    };
    SelectAvailability {
        models,
        note: Some(note),
    }
}

/// The login that will serve a selected route, when only one can.
pub(super) fn serving_identity(
    store: &SharedStore,
    selected: &SelectedModelRoute,
    credentials: &SharedBrocaCredentials,
) -> Result<Option<striatum_core::route_state_store::ProviderOutcome>, ModuleError> {
    let facts = store
        .get_facts()
        .map_err(|e| ModuleError::Message(e.to_string()))?;
    let Some(fact) = facts.iter().find(|f| {
        f.provider_id == selected.model.provider_id && f.model_id == selected.model.model_id
    }) else {
        return Ok(None);
    };
    let identities = credentials
        .lock()
        .ok()
        .map(|c| c.serving_identities(fact))
        .unwrap_or_default();
    let [(credential, account)] = identities.as_slice() else {
        return Ok(None);
    };
    Ok(Some(striatum_core::route_state_store::ProviderOutcome {
        account_ref: account.clone().unwrap_or_else(|| credential.clone()),
        credential_id: Some(credential.clone()),
        resets_at_ms: None,
        credential_refusal: None,
        ..Default::default()
    }))
}

/// Build the decision audit row from a selection or the refusal that prevented one.
pub(super) fn decision_input_for(
    target_agent: &str,
    requirements: &ModelRequirements,
    selected: Option<&SelectedModelRoute>,
    no_route: Option<&NoRouteError>,
    params: &SelectParams,
    provenance: Option<&DecisionProvenance>,
    policy_sources: Option<&str>,
) -> DecisionInput {
    let requirements_json = serde_json::to_string(requirements).unwrap_or_else(|_| "null".into());
    let quota_signal_json = provenance.map(|value| value.quota_signal_json.clone());
    let policy_revision = provenance.map(|value| value.policy_revision.clone());
    let anchor_version = provenance.map_or(ANCHOR_VERSION, |value| value.anchor_version);
    let consumer = params
        .consumer
        .or_else(|| select_policy::Consumer::from_id(target_agent))
        .map(|consumer| consumer.exclusion_group().to_owned());
    match selected {
        Some(sel) => DecisionInput {
            allowed_account_class: Default::default(),
            allowed_providers_json: params
                .allowed_providers
                .as_ref()
                .map(|ids| serde_json::to_string(ids).unwrap()),
            consumer,
            decision_id: None,
            decision_kind: "single".into(),
            task_id: params.task_id.clone(),
            parent_session_id: params.parent_session_id.clone(),
            harness: params.harness.as_deref().map(str::to_owned),
            project_root: params
                .project_root
                .as_deref()
                .filter(|value| !value.trim().is_empty())
                .map(str::to_owned),
            project_id: params
                .scope
                .as_ref()
                .and_then(|scope| scope.project_id.clone()),
            workdir: params
                .scope
                .as_ref()
                .and_then(|scope| scope.workdir.clone()),
            send_id: params.send_id.clone(),
            target_agent: target_agent.to_string(),
            requirements_json,
            selected_route_key: Some(sel.route_id.legacy_route_key()),
            selected_provider_id: Some(sel.route_id.capacity().provider().to_owned()),
            selected_model_id: Some(sel.route_id.capacity().model().to_owned()),
            selected_variant: sel.prompt_params.variant.clone(),
            score_json: serde_json::to_string(&sel.score).unwrap_or_else(|_| "null".into()),
            rejected_json: serde_json::to_string(&sel.rejected).unwrap_or_else(|_| "[]".into()),
            explanation_json: Some(
                serde_json::to_string(&sel.explanation).unwrap_or_else(|_| "[]".into()),
            ),
            quota_signal_json,
            policy_revision,
            model_chosen_by: None,
            anchor_version,
        },
        None => {
            let failure = no_route.expect("a refusal decision must preserve its routing failure");
            DecisionInput {
                allowed_account_class: Default::default(),
                allowed_providers_json: params
                    .allowed_providers
                    .as_ref()
                    .map(|ids| serde_json::to_string(ids).unwrap()),
                consumer,
                decision_id: None,
                decision_kind: "single".into(),
                task_id: params.task_id.clone(),
                parent_session_id: params.parent_session_id.clone(),
                harness: params.harness.as_deref().map(str::to_owned),
                project_root: params
                    .project_root
                    .as_deref()
                    .filter(|value| !value.trim().is_empty())
                    .map(str::to_owned),
                project_id: params
                    .scope
                    .as_ref()
                    .and_then(|scope| scope.project_id.clone()),
                workdir: params
                    .scope
                    .as_ref()
                    .and_then(|scope| scope.workdir.clone()),
                send_id: params.send_id.clone(),
                target_agent: target_agent.to_string(),
                requirements_json,
                selected_route_key: None,
                selected_provider_id: None,
                selected_model_id: None,
                selected_variant: None,
                score_json: {
                    let mut score = json!({"candidates": failure.candidates});
                    if let Some(scale) = &failure.quality_scale {
                        score["qualityScale"] = json!(scale);
                    }
                    score.to_string()
                },
                rejected_json: serde_json::to_string(&failure.rejected)
                    .unwrap_or_else(|_| "[]".into()),
                explanation_json: Some(
                    serde_json::to_string(&json!({
                        "failureReason": failure.reason.as_str(),
                        "message": failure.refusal_message(),
                        "bestRejected": failure.best_rejected.as_ref(),
                        "earliestReset": failure.earliest_reset,
                        "earliestResetRoute": failure.earliest_reset_route.as_ref().map(striatum_core::RouteId::legacy_route_key),
                        "blockingCauses": failure.blocking_causes(),
                        "policySources": policy_sources,
                        "workload": serde_json::Value::Null,
                    }))
                    .unwrap_or_else(|_| "{}".into()),
                ),
                quota_signal_json,
                policy_revision,
                model_chosen_by: None,
                anchor_version,
            }
        }
    }
}

// Both the route and EVENT reader enter here, so legacy caller authorization
// and account-context construction cannot drift between delivery paths.
#[allow(clippy::too_many_arguments)]
pub(crate) fn answer_legacy_account(
    method: &str,
    body: &[u8],
    params: &serde_json::Value,
    principal: &str,
    store: &SharedStore,
    broca_credentials: &SharedBrocaCredentials,
    config: &Arc<config_overrides::LiveConfig>,
    call: Option<account_selection::call_log::AccountCall>,
    budget: Option<routing_v1::budget::Pass>,
    limits: Option<&routing_v1::resolved_limits::CallerBearingLimits>,
    decision: &account_selection::RequestDecision,
    choice: Option<&cortexkit_role_routing::errors::SpendingChoice>,
) -> account_selection::OpReply {
    if method == account_selection::ACCOUNT_OBSERVE_OP
        && params["caller"]["runner"].as_str().is_some_and(|runner| {
            principal != format!("reserved:{}", runner.trim().to_ascii_lowercase())
        })
    {
        return account_selection::OpReply::Error {
            code: "account_not_authorized".into(),
            message: "observation caller.runner must match the authenticated module".into(),
            detail: None,
        };
    }
    let budget_trace = budget.clone();
    crate::account_refusal_log::record_if(
        method,
        principal,
        params,
        || {
            if method == account_selection::ACCOUNT_FOR_OP
                && config.account_flags().enabled
                && !crate::broca_credentials::wait_for_first_listing(broca_credentials)
            {
                return crate::broca_credentials::listing_not_ready(
                    params,
                    account_selection::admission::parse_account_for(params).is_ok(),
                );
            }
            let policy = striatum_core::accounts::AllocatorPolicy {
                model_pools: config.quota_model_pools_ref().to_vec(),
                ..Default::default()
            };
            // The contract has no `store_error` or `internal_error` for
            // `route.account_for`; a context that cannot load is transient
            // unavailability, not a transport failure.
            let load = if choice.is_some() {
                account_selection::ClassContext::load_for_choice
            } else {
                account_selection::ClassContext::load
            };
            let classes = match load(
                store,
                broca_credentials,
                Arc::clone(config),
                ACCOUNT_QUOTA.get(),
                account_selection::now_ms(),
            ) {
                Ok(classes) => classes,
                Err(error) => {
                    let reply = account_selection::OpReply::Error {
                        code: "account_selection_unavailable".to_string(),
                        message: format!("routing could not load account context: {error}"),
                        detail: Some(json!({
                            "code": "account_selection_unavailable",
                            "retry_after_s": null,
                            "decision_id": null,
                            "exclusions": [],
                        })),
                    };
                    return reply;
                }
            };
            let ctx = account_selection::Ctx {
                store: store.as_ref(),
                accounts: ACCOUNT_QUOTA.get(),
                flags: config.account_flags(),
                policy: &policy,
                now_ms: account_selection::now_ms(),
                classes: Some(classes),
            };
            account_selection::handle_with_budget(
                method, body, principal, &ctx, call, budget, limits, decision, choice,
            )
        },
        || !budget_trace.as_ref().is_some_and(|pass| pass.rolled_back()),
    )
}
