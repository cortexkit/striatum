//! Decodes an app's personal model inventory without consulting routing state.

use std::collections::{HashMap, HashSet};
use std::fmt;
use std::marker::PhantomData;
use std::num::NonZeroU64;
use std::path::Path;

use serde::de::{
    value::MapAccessDeserializer, DeserializeOwned, IntoDeserializer, MapAccess, Visitor,
};
use serde::{Deserialize, Deserializer, Serialize};
use serde_json::Value;
use striatum_core::personal_models::{self, ApprovedOrders, ChoiceIdentity, Consumer, ModelChoice};
use subc_protocol::ErrorBody;

use crate::config_overrides::{
    live_config,
    personal_models::{Consumer as SettingsConsumer, PersonalModelHarness},
};

pub(crate) const OP: &str = "route.personal_model";

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Envelope {
    method: String,
    params: Value,
}

/// Called only after authorizing the owner on the service bind. The inventory
/// identifies the app profile; it does not confer any routing permissions.
pub(crate) fn answer(
    body: &[u8],
    config_path: &Path,
    stamped_project: Option<&str>,
) -> Result<impl Serialize, ErrorBody> {
    let invalid = || ErrorBody::new("invalid_request", "invalid personal model request");
    let envelope: Envelope = serde_json::from_slice(body).map_err(|_| invalid())?;
    if envelope.method != OP {
        return Err(invalid());
    }
    let request = Request::decode(&envelope.params).map_err(|_| invalid())?;
    // Settings define the app names. An app they don't know has no saved orders.
    let harness: Option<PersonalModelHarness> =
        serde_json::from_value(Value::from(request.harness())).ok();
    let settings = live_config(config_path);
    let orders = harness
        .map(|harness| settings.personal_model_orders(harness, request.profile(), stamped_project))
        .unwrap_or_default();
    let (profile, project) = orders.as_policy();
    Ok(request.select(&profile, project.as_ref()))
}

pub(super) struct Request {
    wire: WireRequest,
    task: TaskKind,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct WireRequest {
    task: String,
    #[serde(deserialize_with = "object")]
    app_models: AppModels,
    #[serde(deserialize_with = "objects")]
    tried: Vec<Binding>,
    #[serde(default, deserialize_with = "present_object")]
    chat_model: Option<Binding>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct AppModels {
    format: u64,
    #[serde(deserialize_with = "object")]
    app: App,
    #[serde(rename = "read_at_ms")]
    _read_at_ms: u64,
    complete: bool,
    #[serde(deserialize_with = "object")]
    default_model: ModelName,
    #[serde(deserialize_with = "objects")]
    sign_ins: Vec<SignIn>,
    #[serde(deserialize_with = "objects")]
    models: Vec<AppModel>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct App {
    profile: String,
    harness: String,
    version: String,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ModelName {
    provider: String,
    model: String,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct SignIn {
    id: String,
    provider: String,
    #[serde(rename = "names", deserialize_with = "string_enum")]
    _names: SignInNaming,
    #[serde(rename = "kind", deserialize_with = "string_enum")]
    _kind: SignInKind,
    #[serde(rename = "address", deserialize_with = "string_enum")]
    _address: SignInAddress,
}

fn string_enum<'de, D, T>(deserializer: D) -> Result<T, D::Error>
where
    D: Deserializer<'de>,
    T: DeserializeOwned,
{
    T::deserialize(String::deserialize(deserializer)?.into_deserializer())
}

// Serde's named structs can also deserialize from positional arrays. On this
// boundary every record is an object so only the named members are accepted.
fn object<'de, D, T>(deserializer: D) -> Result<T, D::Error>
where
    D: Deserializer<'de>,
    T: Deserialize<'de>,
{
    struct ObjectVisitor<T>(PhantomData<T>);

    impl<'de, T: Deserialize<'de>> Visitor<'de> for ObjectVisitor<T> {
        type Value = T;

        fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
            formatter.write_str("an object")
        }

        fn visit_map<M: MapAccess<'de>>(self, map: M) -> Result<T, M::Error> {
            T::deserialize(MapAccessDeserializer::new(map))
        }
    }

    deserializer.deserialize_map(ObjectVisitor(PhantomData))
}

fn objects<'de, D, T>(deserializer: D) -> Result<Vec<T>, D::Error>
where
    D: Deserializer<'de>,
    T: Deserialize<'de>,
{
    #[derive(Deserialize)]
    #[serde(bound(deserialize = "T: Deserialize<'de>"))]
    struct Object<T>(#[serde(deserialize_with = "object")] T);

    Vec::<Object<T>>::deserialize(deserializer)
        .map(|objects| objects.into_iter().map(|object| object.0).collect())
}

fn present_object<'de, D, T>(deserializer: D) -> Result<Option<T>, D::Error>
where
    D: Deserializer<'de>,
    T: Deserialize<'de>,
{
    object(deserializer).map(Some)
}

#[derive(Deserialize)]
#[serde(rename_all = "snake_case")]
enum SignInNaming {
    Credential,
    Environment,
    Provider,
}

#[derive(Deserialize)]
#[serde(rename_all = "snake_case")]
enum SignInKind {
    Oauth,
    Key,
    External,
    None,
    Unknown,
}

#[derive(Deserialize)]
#[serde(rename_all = "snake_case")]
enum SignInAddress {
    Loopback,
    Private,
    Internet,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct AppModel {
    provider: String,
    model: String,
    sign_in: String,
    context: Option<u64>,
    output: Option<u64>,
    efforts: Vec<String>,
    #[serde(rename = "input")]
    _input: Option<u64>,
    #[serde(
        default,
        rename = "price_per_million",
        deserialize_with = "present_object"
    )]
    _price: Option<PricePerMillion>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct PricePerMillion {
    #[serde(rename = "input")]
    _input: f64,
    #[serde(rename = "output")]
    _output: f64,
    #[serde(rename = "cache_read")]
    _cache_read: Option<f64>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Binding {
    provider: String,
    model: String,
    effort: Option<String>,
    sign_in: String,
}

impl Binding {
    fn identity(&self) -> ChoiceIdentity<'_> {
        ChoiceIdentity {
            model: ModelChoice {
                provider: &self.provider,
                model: &self.model,
                effort: self.effort.as_deref(),
            },
            sign_in: &self.sign_in,
        }
    }
}

#[derive(Clone, Copy)]
enum TaskKind {
    Summary,
    Nightly { suffix_start: usize },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum DecodeError {
    InvalidShape,
    UnsupportedFormat,
    UnsupportedTask,
    UnexpectedChatModel,
    InvalidProfileId,
    InvalidSignInId,
    InvalidName,
    DuplicateSignInId,
    DuplicateProviderSignIn,
    DuplicateModel,
    InvalidBinding,
}

impl Request {
    pub(super) fn decode(value: &Value) -> Result<Self, DecodeError> {
        // Serde errors may include payload values or names of unexpected members.
        let wire: WireRequest = object(value).map_err(|_| DecodeError::InvalidShape)?;
        let task = task_kind(&wire.task)?;
        if matches!(task, TaskKind::Nightly { .. }) && wire.chat_model.is_some() {
            return Err(DecodeError::UnexpectedChatModel);
        }
        let sign_ins = validate_inventory(&wire.app_models)?;
        for binding in wire.tried.iter().chain(&wire.chat_model) {
            validate_model_name(&binding.provider, &binding.model)?;
            if binding
                .effort
                .as_deref()
                .is_some_and(|effort| !valid_name(effort))
            {
                return Err(DecodeError::InvalidName);
            }
            validate_sign_in_id(&binding.sign_in)?;
            // A previous try or current chat can outlast the app's active sign-in.
            // The same known ID, however, cannot denote a different provider.
            if sign_ins
                .get(binding.sign_in.as_str())
                .is_some_and(|provider| *provider != binding.provider.as_str())
            {
                return Err(DecodeError::InvalidBinding);
            }
        }
        Ok(Self { wire, task })
    }

    /// An exact profile lookup key from the authenticated owner's inventory.
    pub(super) fn profile(&self) -> &str {
        &self.wire.app_models.app.profile
    }

    /// An exact harness lookup key from the inventory, not caller attestation.
    pub(super) fn harness(&self) -> &str {
        &self.wire.app_models.app.harness
    }

    /// Select only from this inventory, using orders for its profile and the
    /// project ID from the daemon's scope stamp.
    pub(super) fn select(
        &self,
        profile: &ApprovedOrders<'_>,
        project: Option<&ApprovedOrders<'_>>,
    ) -> Reply {
        let app = &self.wire.app_models;
        let efforts: Vec<Vec<&str>> = app
            .models
            .iter()
            .map(|model| model.efforts.iter().map(String::as_str).collect())
            .collect();
        let inventory: Vec<_> = app
            .models
            .iter()
            .zip(&efforts)
            .map(|(model, efforts)| personal_models::InventoryEntry {
                provider: &model.provider,
                model: &model.model,
                sign_in: &model.sign_in,
                supported_efforts: efforts,
                context_limit: model.context,
                output_limit: model.output,
            })
            .collect();
        let tried: Vec<_> = self.wire.tried.iter().map(Binding::identity).collect();
        let (consumer, chat) = match self.task {
            TaskKind::Summary => (
                Consumer::Summary,
                self.wire.chat_model.as_ref().map(Binding::identity),
            ),
            TaskKind::Nightly { suffix_start } => (
                Consumer::Nightly {
                    task: &self.wire.task[suffix_start..],
                },
                None,
            ),
        };
        let result = personal_models::choose(personal_models::ChooseInput {
            inventory: &inventory,
            complete: app.complete,
            chat,
            tried: &tried,
            consumer,
            profile,
            project,
        });
        match result {
            Ok(selection) => Reply::Choice(selection.into()),
            Err(reason) => Reply::None(reason.into()),
        }
    }
}

fn task_kind(task: &str) -> Result<TaskKind, DecodeError> {
    match SettingsConsumer::parse(task) {
        Some(SettingsConsumer::Summary) => Ok(TaskKind::Summary),
        // An empty suffix can only use the generic dream order.
        Some(SettingsConsumer::Dream) => Ok(TaskKind::Nightly {
            suffix_start: task.len(),
        }),
        Some(SettingsConsumer::Task(suffix)) => Ok(TaskKind::Nightly {
            suffix_start: task.len() - suffix.len(),
        }),
        None => Err(DecodeError::UnsupportedTask),
    }
}

fn validate_inventory(app: &AppModels) -> Result<HashMap<&str, &str>, DecodeError> {
    if app.format != 1 {
        return Err(DecodeError::UnsupportedFormat);
    }
    if !valid_name(&app.app.profile) {
        return Err(DecodeError::InvalidProfileId);
    }
    if !valid_name(&app.app.harness) || !valid_name(&app.app.version) {
        return Err(DecodeError::InvalidName);
    }
    validate_model_name(&app.default_model.provider, &app.default_model.model)?;

    let mut sign_ins = HashMap::with_capacity(app.sign_ins.len());
    let mut providers = HashSet::with_capacity(app.sign_ins.len());
    for sign_in in &app.sign_ins {
        validate_sign_in_id(&sign_in.id)?;
        if !valid_name(&sign_in.provider) {
            return Err(DecodeError::InvalidName);
        }
        if sign_ins
            .insert(sign_in.id.as_str(), sign_in.provider.as_str())
            .is_some()
        {
            return Err(DecodeError::DuplicateSignInId);
        }
        if !providers.insert(sign_in.provider.as_str()) {
            return Err(DecodeError::DuplicateProviderSignIn);
        }
    }

    let mut names = HashSet::with_capacity(app.models.len());
    for model in &app.models {
        validate_model_name(&model.provider, &model.model)?;
        if !model.efforts.iter().all(|effort| valid_name(effort)) {
            return Err(DecodeError::InvalidName);
        }
        validate_sign_in_id(&model.sign_in)?;
        if sign_ins.get(model.sign_in.as_str()).copied() != Some(model.provider.as_str()) {
            return Err(DecodeError::InvalidBinding);
        }
        if !names.insert((model.provider.as_str(), model.model.as_str())) {
            return Err(DecodeError::DuplicateModel);
        }
    }
    Ok(sign_ins)
}

fn validate_model_name(provider: &str, model: &str) -> Result<(), DecodeError> {
    if valid_name(provider) && valid_name(model) {
        Ok(())
    } else {
        Err(DecodeError::InvalidName)
    }
}

fn validate_sign_in_id(id: &str) -> Result<(), DecodeError> {
    if valid_name(id) {
        Ok(())
    } else {
        Err(DecodeError::InvalidSignInId)
    }
}

fn valid_name(name: &str) -> bool {
    !name.is_empty() && !name.chars().any(|ch| ch.is_whitespace() || ch.is_control())
}

#[derive(Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub(super) enum Reply {
    Choice(Choice),
    None(NoChoice),
}

#[derive(Debug, PartialEq, Eq, Serialize)]
pub(super) struct Choice {
    provider: String,
    model: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    effort: Option<String>,
    sign_in: String,
    context: NonZeroU64,
    output: NonZeroU64,
    source: ChoiceSource,
}

#[derive(Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
enum ChoiceSource {
    Configured,
    Chat,
}

impl From<personal_models::Selection<'_>> for Choice {
    fn from(choice: personal_models::Selection<'_>) -> Self {
        let identity = choice.identity;
        Self {
            provider: identity.model.provider.to_owned(),
            model: identity.model.model.to_owned(),
            effort: identity.model.effort.map(str::to_owned),
            sign_in: identity.sign_in.to_owned(),
            context: choice.context_limit,
            output: choice.output_limit,
            source: match choice.source {
                personal_models::ChoiceSource::Configured => ChoiceSource::Configured,
                personal_models::ChoiceSource::Chat => ChoiceSource::Chat,
            },
        }
    }
}

#[derive(Debug, PartialEq, Eq, Serialize)]
pub(super) struct NoChoice {
    code: NoChoiceCode,
    retryable: bool,
}

#[derive(Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
enum NoChoiceCode {
    InventoryIncomplete,
    CostUnknown,
    NotRunnable,
    TriedOut,
}

impl From<personal_models::NoChoice> for NoChoice {
    fn from(reason: personal_models::NoChoice) -> Self {
        use personal_models::NoChoice::*;

        Self {
            code: match reason {
                Incomplete => NoChoiceCode::InventoryIncomplete,
                CostUnknown => NoChoiceCode::CostUnknown,
                NotRunnable => NoChoiceCode::NotRunnable,
                TriedOut => NoChoiceCode::TriedOut,
            },
            retryable: reason == Incomplete,
        }
    }
}

#[cfg(test)]
#[path = "personal_model_tests.rs"]
mod tests;
