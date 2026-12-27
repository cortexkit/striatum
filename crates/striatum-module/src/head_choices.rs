use super::*;
use cortexkit_claustrum_client::ListedCredential;
use cortexkit_role_routing::head_choices::EmptyReason;
use striatum_store::PublishedEfforts;

use crate::broca_credentials::CredentialData;
use crate::storage_answers::StoreFailure;

mod ladder;
pub(crate) use ladder::ladder_choices;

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

#[derive(Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
enum Billing {
    Subscription,
    #[serde(rename = "per_token")]
    PayPerToken,
}

#[derive(Clone, Copy)]
enum PickerMode {
    List,
    FindSettingsExclusion,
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

fn store_error(error: impl Into<StoreFailure>) -> ErrorBody {
    let failure: StoreFailure = error.into();
    let mut body = failure.body();
    if body.code == "store_error" {
        body.message = "Routing couldn't read its stored model facts, so it can't list a head's choices right now. Try again.".into();
    }
    body
}

fn ready_catalog(
    credentials: &BrocaCredentials,
) -> Result<&fusiform_catalog::CatalogSnapshot, ErrorBody> {
    if credentials.listing_version().is_none() {
        return Err(not_ready());
    }
    credentials
        .catalog_snapshot
        .as_deref()
        .ok_or_else(not_ready)
}

fn picker_facts(
    facts: &[ModelFact],
    credentials: &BrocaCredentials,
) -> (Vec<ModelFact>, BTreeMap<String, String>) {
    let mut facts = facts.to_vec();
    credentials.catalog_retirements.overlay(&mut facts);
    let aliases = credentials.catalog_targets(&facts);
    striatum_core::score_alias::append_alias_rows(&mut facts, &aliases);
    (facts, aliases)
}

fn pickable_fact(fact: &ModelFact, classifier: bool) -> bool {
    // Choosing an exact decision model for a classifier does not require the
    // quality scores used to rank chat models.
    let classifier_decision = classifier
        && fact.model_kind.as_deref().is_some_and(|kind| {
            striatum_core::model_facts::CLASSIFIER_SERVING_KINDS.contains(&kind)
        });
    striatum_core::model_facts::llm_classification_rejection(fact, classifier).is_none()
        && !fact.decommissioned
        && !fact.is_deprecated_upstream()
        && (classifier_decision
            || fact.score_provenance != striatum_core::ScoreProvenance::Unscored)
        && (classifier || fact.supports_tool_use == Some(true))
}

fn group_models(facts: &[ModelFact]) -> BTreeMap<(&str, &str), Vec<&ModelFact>> {
    let mut grouped: BTreeMap<_, Vec<_>> = BTreeMap::new();
    for fact in facts {
        grouped
            .entry((fact.provider_id.as_str(), fact.model_id.as_str()))
            .or_default()
            .push(fact);
    }
    grouped
}

pub(crate) fn supported_variants(
    published: Option<&PublishedEfforts>,
    rows: &[&ModelFact],
) -> Vec<String> {
    match published {
        Some(PublishedEfforts::Published(values)) => values.clone(),
        _ => rows.iter().filter_map(|row| row.variant.clone()).collect(),
    }
}

struct PickerAccounts<'a> {
    credentials: &'a BrocaCredentials,
    config: &'a config_overrides::LiveConfig,
    providers: broca_credentials::AuthCatalog,
}

impl PickerAccounts<'_> {
    fn reachable_credentials(
        &self,
        runner: &routing_v1::runners::EffectiveRunner,
        fact: &ModelFact,
    ) -> Vec<ListedCredential> {
        self.credentials
            .listed_credentials()
            .iter()
            .filter(|row| {
                broca_credentials::credential_serves_fact(
                    row,
                    fact,
                    &self.providers,
                    self.credentials,
                ) && routing_v1::runners::can_offer_account(
                    &runner.policy.module,
                    runner.follows_account_choice,
                    row,
                ) && fact
                    .billing_plane
                    .as_ref()
                    .is_none_or(|plane| row.auth_method.as_deref() == Some(&plane.auth_method))
            })
            .cloned()
            .collect()
    }

    fn class<'r>(
        &self,
        rows: &'r [ListedCredential],
        fact: &ModelFact,
        borrowed: bool,
        priced_per_token: bool,
    ) -> account_selection::class_context::RouteClass<'r> {
        // A picker describes coverage, not whether an account has quota now.
        account_selection::class_context::resolve_class(
            rows,
            fact,
            &self.providers,
            self.credentials,
            &self.config.compiled_routing_policy().subscription,
            borrowed,
            priced_per_token,
            false,
            |_| true,
        )
    }
}

pub(crate) fn choices_for_harness(
    store: &SqliteRouteStateStore,
    config: &config_overrides::LiveConfig,
    credentials: &BrocaCredentials,
    module: &str,
    harness: Option<&str>,
) -> Result<serde_json::Value, ErrorBody> {
    choices(store, config, credentials, module, harness, None, true)
}

/// The same list for a preview, with the details of each effort. The preview
/// passes the blocks it has captured, so that all its answers describe one
/// moment.
pub(crate) fn choices_with_preview(
    store: &SqliteRouteStateStore,
    config: &config_overrides::LiveConfig,
    credentials: &BrocaCredentials,
    module: &str,
    harness: Option<&str>,
    preview: Option<&striatum_store::BlockState>,
) -> Result<serde_json::Value, ErrorBody> {
    choices(store, config, credentials, module, harness, preview, false)
}

fn choices(
    store: &SqliteRouteStateStore,
    config: &config_overrides::LiveConfig,
    credentials: &BrocaCredentials,
    module: &str,
    harness: Option<&str>,
    preview: Option<&striatum_store::BlockState>,
    include_causes: bool,
) -> Result<serde_json::Value, ErrorBody> {
    let snapshot = ready_catalog(credentials)?;
    let (catalog_version, _) = snapshot.provider_index();
    let catalog_version = catalog_version.to_string();
    let serving_catalog = store.get_selection_catalog().map_err(store_error)?;
    let efforts = routing_v1::efforts::Efforts {
        models: serving_catalog.efforts.clone(),
        ..Default::default()
    };
    let (mut facts, aliases) = picker_facts(&serving_catalog.facts, credentials);
    facts.retain(|fact| fact.mode_of.is_none());
    config.apply(&mut facts);
    let now_ms = now_ms();
    match preview {
        Some(blocks) => blocks.overlay_model_retirements(&mut facts),
        None => crate::account_state::published(store, now_ms as i64)
            .map_err(store_error)?
            .overlay_model_retirements(&mut facts),
    }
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
    let choices = |mode| {
        picker_models(
            &facts,
            &aliases,
            reasoning,
            &efforts,
            &registry,
            runner,
            credentials,
            config,
            module,
            now_ms,
            preview.is_some(),
            mode,
        )
    };
    let models = choices(PickerMode::List);
    let mut reply =
        json!({"catalog_version": catalog_version, "runner_module": module, "models": models});
    if models.is_empty() {
        use routing_v1::runners::PickerLists;

        let cause_module = include_causes.then_some(runner.policy.module.as_str());
        let reason = match runner.picker_lists(credentials, harness, now_ms) {
            PickerLists::Pending => EmptyReason::ListPending,
            PickerLists::ProgramAbsent(Some(reason)) => reason,
            PickerLists::ProgramAbsent(None) | PickerLists::Unknown => return Ok(reply),
            PickerLists::Ready { any_entry } => {
                // Check the same picker with only the admission rules removed.
                // A credential alone does not establish that the runner places a model.
                if !choices(PickerMode::FindSettingsExclusion).is_empty() {
                    EmptyReason::SwitchedOff
                } else if !credentials.listing_serves_selection(now_ms)
                    || a_login_serves_a_listed_model(&facts, runner, credentials, config)
                    || (!any_entry && credentials.has_working_model_login())
                {
                    // Either the vault's list is too old to judge its logins, or
                    // a login works and the models are what a chat can't use.
                    // A bare empty list doesn't show that a program is absent.
                    return Ok(reply);
                } else {
                    // Routing can't see whether a fitting login is among the keys
                    // that it may not list.
                    let withheld = credentials.withheld_chat_groups();
                    if !withheld.is_empty() {
                        set_empty(
                            &mut reply,
                            EmptyReason::KeysWithheld,
                            &withheld,
                            cause_module,
                        );
                        return Ok(reply);
                    }
                    EmptyReason::NoLoginFits
                }
            }
        };
        set_empty(&mut reply, reason, &[], cause_module);
    }
    Ok(reply)
}

fn set_empty(
    reply: &mut serde_json::Value,
    reason: EmptyReason,
    categories: &[&str],
    cause_module: Option<&str>,
) {
    let causes = cause_module
        .and_then(|module| crate::causes::picker::for_reason(&reason, module, categories));
    let mut empty = json!({"reason": reason});
    if !categories.is_empty() {
        empty["categories"] = json!(categories);
    }
    reply["empty"] = empty;
    crate::causes::attach_to_fields(
        reply.as_object_mut().expect("picker result object"),
        causes.as_ref(),
    );
}

/// Have the runners asked again when a person was shown no model that a program
/// could list by now. Runners send no notice when their lists change, and a program
/// that was installed a moment ago would otherwise stay empty for minutes.
pub(crate) fn follow_empty_answer(reply: &serde_json::Value, credentials: &CredentialData) {
    let shown = reply["models"]
        .as_array()
        .is_none_or(|models| !models.is_empty());
    // A list that is still missing is asked for already, and one that routing
    // settings leave empty stays empty. An absent program may have come back.
    let settled = matches!(
        reply["empty"]["reason"].as_str(),
        Some("list_pending" | "switched_off")
    );
    if !shown && !settled {
        credentials.ask_for_first_models(now_ms());
    }
}

/// Whether a login that works, or none at all, serves a model on the runner's
/// list, whatever keeps that model out of a chat.
fn a_login_serves_a_listed_model(
    facts: &[ModelFact],
    runner: &routing_v1::runners::EffectiveRunner,
    credentials: &BrocaCredentials,
    config: &config_overrides::LiveConfig,
) -> bool {
    let accounts = PickerAccounts {
        credentials,
        config,
        providers: facts.iter().collect(),
    };
    facts.iter().any(|fact| {
        let capacity = *fact.route_id().capacity();
        runner.has_keyless_model(capacity)
            || (runner.reaches_picker_model(capacity)
                && accounts
                    .reachable_credentials(runner, fact)
                    .iter()
                    .any(|row| row.condition.is_none()))
    })
}

/// With no runner chosen in the settings UI, a model leaves chat only when
/// none of its enrolled session runners would list it.
pub(crate) fn page_models(
    serving_catalog: &striatum_store::CatalogFactsSnapshot,
    config: &config_overrides::LiveConfig,
    credentials: &BrocaCredentials,
    blocks: &striatum_store::BlockState,
    now_ms: u64,
) -> std::collections::BTreeSet<String> {
    let Some(reasoning) = serving_catalog.reasoning.as_deref() else {
        return Default::default();
    };
    let efforts = routing_v1::efforts::Efforts {
        models: serving_catalog.efforts.clone(),
        ..Default::default()
    };
    let (mut facts, aliases) = picker_facts(&serving_catalog.facts, credentials);
    facts.retain(|fact| fact.mode_of.is_none());
    config.apply(&mut facts);
    blocks.overlay_model_retirements(&mut facts);
    let registry = routing_v1::runners::Registry::build_for_selection(
        config,
        credentials,
        &facts,
        now_ms,
        None,
    );
    let mut models = std::collections::BTreeSet::new();
    // No known session runner means there are no chat choices to compare.
    // It does not make the work and settings effects incomplete.
    for policy in registry.policies() {
        let Some(runner) = registry
            .get(&policy.module)
            .filter(|runner| runner.starts_sessions)
        else {
            continue;
        };
        for model in picker_models(
            &facts,
            &aliases,
            reasoning,
            &efforts,
            &registry,
            runner,
            credentials,
            config,
            &policy.module,
            now_ms,
            false,
            PickerMode::List,
        ) {
            if let (Some(provider), Some(model)) =
                (model["provider"].as_str(), model["model"].as_str())
            {
                models.insert(striatum_core::make_capacity_key(provider, model));
            }
        }
    }
    models
}

#[allow(clippy::too_many_arguments)]
fn picker_models(
    facts: &[ModelFact],
    aliases: &BTreeMap<String, String>,
    reasoning: &striatum_store::ReasoningCatalog,
    efforts: &routing_v1::efforts::Efforts,
    registry: &routing_v1::runners::Registry,
    runner: &routing_v1::runners::EffectiveRunner,
    credentials: &BrocaCredentials,
    config: &config_overrides::LiveConfig,
    module: &str,
    now_ms: u64,
    effort_detail: bool,
    mode: PickerMode,
) -> Vec<serde_json::Value> {
    let accounts = PickerAccounts {
        credentials,
        config,
        providers: facts.iter().collect(),
    };
    // The same rule as `plan_coverage::free_routes`, one model at a time: a
    // plan that lists all its models at zero says nothing about one of them.
    let priced: std::collections::HashSet<&str> = facts
        .iter()
        .filter(|fact| fact.states_a_price())
        .map(|fact| fact.provider_id.as_str())
        .collect();
    let mut models = Vec::new();
    for ((provider, model), mut rows) in group_models(facts) {
        // Match pin resolution's preference for the unqualified fact row.
        rows.sort_by(|a, b| a.variant.cmp(&b.variant));
        let fact = rows[0];
        if !pickable_fact(fact, false) {
            continue;
        }
        let capacity = striatum_core::CapacityId::from_parts(provider, model);
        let keyless = runner.has_keyless_model(capacity);
        let reachable_credentials = if keyless {
            Vec::new()
        } else {
            accounts.reachable_credentials(runner, fact)
        };
        let alias = aliases.contains_key(provider);
        let gateway_alias = alias
            && reachable_credentials
                .iter()
                .any(|row| row.auth_method.as_deref() == Some("gateway"));
        if alias && keyless {
            continue;
        }
        // The accounts the picker describes, and whether they are plan-covered,
        // so levels are offered on the same account class selection uses.
        let (subscription, class_rows) = if keyless {
            (false, Vec::new())
        } else {
            let class = accounts.class(&reachable_credentials, fact, alias, false);
            if class.rows.iter().all(|row| row.condition.is_some()) && !class.rows.is_empty() {
                continue;
            }
            if alias
                && !gateway_alias
                && !class
                    .rows
                    .iter()
                    .any(|row| row.auth_method.as_deref() == Some("apikey"))
            {
                continue;
            }
            (class.subscription, class.rows)
        };
        let cost = if keyless
            || (fact.states_free_rates() && (!subscription || priced.contains(provider)))
        {
            config_overrides::RouteCost::Free
        } else if subscription {
            config_overrides::RouteCost::Covered
        } else {
            config_overrides::RouteCost::PayPerUse
        };
        let allowed = |variant: Option<&str>, pinned: bool| match mode {
            PickerMode::List => {
                let route = striatum_core::RouteId::with_capacity(capacity, variant);
                config.route_allowed_with_default("head", &route.legacy_route_key(), pinned, cost)
                    && registry.runs(module, route)
            }
            PickerMode::FindSettingsExclusion => runner.reaches_picker_model(capacity),
        };
        let published = variant_policy::published(reasoning, &aliases, provider, model);
        let mut variants = supported_variants(published, &rows);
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
        let pin_only = fact.named_only
            || !allowed(None, false)
                && !variants.iter().any(|variant| allowed(Some(variant), false));
        let billing = (!keyless).then_some(if subscription {
            Billing::Subscription
        } else {
            Billing::PayPerToken
        });
        let mut service_tiers = vec!["standard".to_string()];
        for level in cortexkit_role_routing::service_tier::ServiceTier::ALL
            .iter()
            .filter(|level| !level.is_standard())
        {
            let tier = level.as_str();
            if class_rows.iter().any(|row| {
                row.condition.is_none()
                    && service_tiers::level_charge(
                        credentials,
                        fact,
                        row,
                        subscription,
                        tier,
                        false,
                        now_ms,
                    )
                    .is_ok()
                    && service_tiers::runner_supports(credentials, runner, fact, row, tier)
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
        if matches!(mode, PickerMode::FindSettingsExclusion) {
            break;
        }
    }
    models
}

pub(super) async fn serve(
    frame: Frame,
    writer: &mpsc::Sender<Frame>,
    store: &SharedStore,
    config: &config_overrides::LiveConfig,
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
            config,
            &guard,
            &params.params.runner_module,
            params.params.harness.as_deref(),
        )
        .inspect(|reply| follow_empty_answer(reply, &guard))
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
