use super::*;
use striatum_store::PublishedEfforts;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Params {
    runner_module: String,
    #[serde(default)]
    harness: Option<String>,
}

#[derive(Serialize)]
struct ModelChoice {
    provider: String,
    model: String,
    pin_only: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    billing: Option<Billing>,
    variants: Vec<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    default_variant: Option<String>,
    service_tiers: Vec<String>,
}

#[derive(Serialize)]
#[serde(rename_all = "snake_case")]
enum Billing {
    Subscription,
    #[serde(rename = "per_token")]
    PayPerToken,
}

static OPERATOR_BINDS: OnceLock<Mutex<HashMap<u16, (u32, bool)>>> = OnceLock::new();

fn operator_binds() -> &'static Mutex<HashMap<u16, (u32, bool)>> {
    OPERATOR_BINDS.get_or_init(|| Mutex::new(HashMap::new()))
}

pub(super) fn remember_bind(
    channel: u16,
    epoch: u32,
    principal: Option<&subc_protocol::Principal>,
    scoped: bool,
    harness: &str,
    _session: &str,
) {
    // Mirror core's operator_route: Callosum attests federated operators;
    // Local direct callers must not be scoped agents.
    let operator = match principal {
        Some(subc_protocol::Principal::Reserved { module_id }) => module_id == "callosum",
        Some(subc_protocol::Principal::Direct) => !scoped && !harness.starts_with("fed-"),
        _ => false,
    };
    if let Ok(mut binds) = operator_binds().lock() {
        binds.insert(channel, (epoch, operator));
    }
}

#[cfg(test)]
pub(super) fn recorded_operator_for_test(channel: u16, epoch: u32) -> Option<bool> {
    operator_binds()
        .lock()
        .unwrap()
        .get(&channel)
        .filter(|(bound, _)| *bound == epoch)
        .map(|(_, operator)| *operator)
}

/// Whether the route was bound by the person at this computer or one of their
/// paired devices, by the rule `remember_bind` recorded at bind time: a local
/// direct route that is not an agent's, or Connected Devices' attested route.
/// A rebind under a new epoch, or no recorded bind, is not an operator route.
pub(crate) fn operator_route(channel: u16, epoch: u32) -> bool {
    operator_binds()
        .lock()
        .ok()
        .and_then(|binds| binds.get(&channel).copied())
        .is_some_and(|(bound, operator)| bound == epoch && operator)
}

pub(super) fn forget_bind(channel: u16, epoch: u32) {
    if let Ok(mut binds) = operator_binds().lock() {
        if binds
            .get(&channel)
            .is_some_and(|(bound, _)| *bound == epoch)
        {
            binds.remove(&channel);
        }
    }
}

fn not_ready() -> ErrorBody {
    ErrorBody {
        code: "routing_not_ready".into(),
        message:
            "Routing is still loading the model catalog and accounts, so it can't list a head's choices yet. Try again in a second."
                .into(),
        detail: Some(json!({"retryable": true, "retry_after_ms": 1000})),
    }
}

fn store_error(_: impl fmt::Display) -> ErrorBody {
    ErrorBody::new(
        "store_error",
        "Routing couldn't read its stored model facts, so it can't list a head's choices right now. Try again.",
    )
}

pub(crate) fn choices_for_harness(
    store: &SqliteRouteStateStore,
    config: &config_overrides::LiveConfig,
    credentials: &BrocaCredentials,
    module: &str,
    harness: Option<&str>,
) -> Result<serde_json::Value, ErrorBody> {
    choices_for_harness_with_effort_detail(store, config, credentials, module, harness, false)
}

pub(crate) fn choices_for_harness_with_effort_detail(
    store: &SqliteRouteStateStore,
    config: &config_overrides::LiveConfig,
    credentials: &BrocaCredentials,
    module: &str,
    harness: Option<&str>,
    effort_detail: bool,
) -> Result<serde_json::Value, ErrorBody> {
    if credentials.listing_version().is_none() {
        return Err(not_ready());
    }
    let snapshot = credentials
        .catalog_snapshot
        .as_ref()
        .ok_or_else(not_ready)?;
    let (catalog_version, _) = snapshot.provider_index();
    let catalog_version = catalog_version.to_string();
    let serving_catalog = store.get_selection_catalog().map_err(store_error)?;
    let efforts = routing_v1::effort_preview::Efforts {
        models: serving_catalog.efforts.clone(),
        workloads: Default::default(),
    };
    let mut facts = serving_catalog.facts.clone();
    credentials.catalog_retirements.overlay(&mut facts);
    let aliases = credentials.catalog_targets(&facts);
    striatum_core::score_alias::append_alias_rows(&mut facts, &aliases);
    facts.retain(|fact| fact.mode_of.is_none());
    config.apply(&mut facts);
    let now_ms = now_ms();
    let registry = routing_v1::runners::Registry::build_for_harness(
        config,
        credentials,
        &facts,
        now_ms,
        harness,
    );
    if let Some(harness) = harness.filter(|harness| {
        !registry
            .get(module)
            .is_some_and(|runner| runner.harnesses.iter().any(|known| known == *harness))
    }) {
        return Err(ErrorBody {
            code: "no_route".into(),
            message: format!("runner {module} does not host harness {harness}"),
            detail: Some(json!({"reason":"harness_unavailable"})),
        });
    }
    let Some(runner) = registry.get(module).filter(|runner| runner.starts_sessions) else {
        return Ok(
            json!({"catalog_version": catalog_version, "runner_module": module, "models": []}),
        );
    };
    let reasoning = serving_catalog.reasoning.as_deref().ok_or_else(not_ready)?;
    let providers = facts.iter().collect();
    let subscription_specs = &config.compiled_routing_policy().subscription;
    let mut grouped: BTreeMap<(&str, &str), Vec<&ModelFact>> = BTreeMap::new();
    for fact in &facts {
        grouped
            .entry((&fact.provider_id, &fact.model_id))
            .or_default()
            .push(fact);
    }
    let mut models = Vec::new();
    for ((provider, model), mut rows) in grouped {
        // Match pin resolution's preference for the unqualified fact row.
        rows.sort_by(|a, b| a.variant.cmp(&b.variant));
        let fact = rows[0];
        if striatum_core::model_facts::llm_classification_rejection(fact, false).is_some()
            || fact.decommissioned
            || fact.is_deprecated_upstream()
            || fact.score_provenance == striatum_core::ScoreProvenance::Unscored
            || fact.supports_tool_use != Some(true)
        {
            continue;
        }
        let capacity = format!("{provider}/{model}");
        let keyless = runner.has_keyless_model(&capacity);
        let reachable_credentials: Vec<_> = if keyless {
            Vec::new()
        } else {
            credentials
                .listed_credentials()
                .iter()
                .filter(|row| {
                    broca_credentials::credential_serves_fact(row, fact, &providers, credentials)
                        && routing_v1::runners::can_offer_account(
                            &runner.policy.module,
                            runner.follows_account_choice,
                            row,
                        )
                        && fact.billing_plane.as_ref().is_none_or(|plane| {
                            row.auth_method.as_deref() == Some(&plane.auth_method)
                        })
                })
                .cloned()
                .collect()
        };
        let alias = aliases.contains_key(provider);
        let gateway_alias = alias
            && reachable_credentials
                .iter()
                .any(|row| row.auth_method.as_deref() == Some("gateway"));
        if alias && keyless {
            continue;
        }
        let subscription = if keyless {
            false
        } else {
            // A picker pin can use any covered account, regardless of temporary
            // quota or refusal fences; use account selection's coverage rule.
            // Check non-gateway aliases against their own subscription policy:
            // borrowing model facts must not make a plan-covered key look metered.
            let class = account_selection::class_context::resolve_class(
                &reachable_credentials,
                fact,
                &providers,
                credentials,
                subscription_specs,
                gateway_alias,
                false,
                false,
                |_| true,
            );
            if class.rows.iter().all(|row| row.condition.is_some()) && !class.rows.is_empty() {
                continue;
            }
            if alias
                && !gateway_alias
                && (class.subscription
                    || !class
                        .rows
                        .iter()
                        .any(|row| row.auth_method.as_deref() == Some("apikey")))
            {
                continue;
            }
            class.subscription
        };
        let allowed = |variant: Option<&str>, pinned: bool| {
            let route = striatum_core::make_route_key(provider, model, variant);
            config.route_allowed_with_default("head", &route, pinned, !keyless && !subscription)
                && registry.runs(module, &route, &capacity)
        };
        let published = variant_policy::published(reasoning, &aliases, provider, model);
        let mut variants = match published {
            Some(PublishedEfforts::Published(values)) => values.clone(),
            _ => rows.iter().filter_map(|row| row.variant.clone()).collect(),
        };
        let catalog_choice =
            efforts.head_default(fact, &aliases, |variant| allowed(Some(variant), true));
        let default_variant = catalog_choice.variant.clone();
        if !matches!(published, Some(PublishedEfforts::Published(_))) {
            variants.extend(default_variant.iter().cloned());
        }
        variants.retain(|variant| allowed(Some(variant), true));
        let mut seen = std::collections::BTreeSet::new();
        variants.retain(|variant| seen.insert(variant.clone()));
        variants.sort();
        let default_variant = default_variant.filter(|variant| variants.contains(variant));
        if !allowed(None, true) && variants.is_empty() {
            continue;
        }
        // A model entry can expose several routes; one automatic route is
        // enough for the entry not to be pin-only on this runner.
        let pin_only =
            !allowed(None, false) && !variants.iter().any(|variant| allowed(Some(variant), false));
        let billing = (!keyless).then_some(if subscription {
            Billing::Subscription
        } else {
            Billing::PayPerToken
        });
        let mut service_tiers = vec!["standard".into()];
        for tier in ["fast", "ultrafast"] {
            if reachable_credentials.iter().any(|row| {
                row.condition.is_none()
                    && service_tiers::model_offers_for_credential(
                        credentials,
                        fact,
                        row,
                        tier,
                        now_ms,
                    )
                    && broca_credentials::credential_serves_fact(row, fact, &providers, credentials)
                    && fact
                        .billing_plane
                        .as_ref()
                        .is_none_or(|plane| row.auth_method.as_deref() == Some(&plane.auth_method))
                    && service_tiers::runner_supports(credentials, runner, fact, row, tier)
                    && service_tiers::plan_rate(
                        &credentials.plan_prices,
                        row,
                        (provider, model),
                        tier,
                        false,
                        now_ms,
                    )
                    .is_some()
            }) {
                service_tiers.push(tier.into());
            }
        }
        service_tiers.sort();
        let mut choice = json!(ModelChoice {
            provider: provider.into(),
            model: model.into(),
            pin_only,
            billing,
            variants,
            default_variant,
            service_tiers,
        });
        if effort_detail {
            catalog_choice.append_to(&mut choice);
        }
        models.push(choice);
    }
    Ok(json!({"catalog_version": catalog_version, "runner_module": module, "models": models}))
}

pub(super) async fn serve(
    frame: Frame,
    writer: &mpsc::Sender<Frame>,
    store: &SharedStore,
    operator_config_path: &Path,
    credentials: &SharedBrocaCredentials,
) -> Result<(), ModuleError> {
    let (ver, channel, epoch, corr) = (
        frame.header.ver,
        frame.header.channel,
        frame.header.epoch,
        frame.header.corr,
    );
    let result = (|| {
        let params = serde_json::from_slice::<MethodParamsBody<Params>>(&frame.body)
            .ok()
            .filter(|body| !body.params.runner_module.is_empty()
                && !body.params.runner_module.chars().any(char::is_whitespace))
            .ok_or_else(|| ErrorBody::new("invalid_request", "Send runner_module naming the head's runner, for example thalamus-harness, and optionally harness naming an exact token from that runner's harnesses. No other fields are accepted."))?;
        cortexkit_role_routing::head_choices::parse_head_choices_request(&json!({
            "runner_module": params.params.runner_module,
            "harness": params.params.harness,
        }))
        .map_err(|refusal| ErrorBody {
            code: refusal.code.to_string(),
            message: refusal.message,
            detail: Some(serde_json::Value::Object(refusal.detail)),
        })?;
        let guard = credentials.lock().map_err(|_| not_ready())?;
        choices_for_harness(
            store,
            &config_overrides::live_config(operator_config_path),
            &guard,
            &params.params.runner_module,
            params.params.harness.as_deref(),
        )
    })();
    let result = match result {
        Ok(result) => result,
        Err(error) => return send_route_error_body(writer, ver, channel, epoch, corr, error).await,
    };
    let response = Frame::build_with_version(
        ver,
        FrameType::Response,
        Flags::new(false, Priority::Interactive, false),
        channel,
        epoch,
        corr,
        serde_json::to_vec(&json!({"result": result})).map_err(ModuleError::Json)?,
    )
    .map_err(|error| ModuleError::Message(error.to_string()))?;
    send(writer, response).await
}
