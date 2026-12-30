//! Orders approved in this computer's Routing settings for a specific app profile.

use schemars::{JsonSchema, Schema, SchemaGenerator};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::borrow::Cow;
use std::collections::{BTreeMap, HashSet};
use striatum_core::personal_models::{ApprovedOrders, ModelChoice, SummaryChoice};

const SUMMARY: &str = "magic-context.summary";
const DREAM: &str = "magic-context.dream";
const DREAM_PREFIX: &str = "magic-context.dream.";
const ID_PATTERN: &str = r"^[^\s\x00-\x1f\x7f-\x9f]+$";
const MODEL_PATTERN: &str = r"^[^/\s\x00-\x1f\x7f-\x9f]+/[^\s\x00-\x1f\x7f-\x9f]+$";
const NIGHTLY_PATTERN: &str = r"^magic-context\.dream(?:\.[^.\s\x00-\x1f\x7f-\x9f]+)+$";

#[derive(Clone, Copy, Debug, Deserialize, Serialize, JsonSchema, PartialEq, Eq, Hash)]
#[serde(rename_all = "lowercase")]
pub(crate) enum PersonalModelHarness {
    Opencode2,
    Pi,
}

#[derive(Clone, Debug, Deserialize, Serialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub(super) struct PersonalModelProfile {
    harness: PersonalModelHarness,
    #[schemars(pattern(ID_PATTERN))]
    profile_id: String,
    choices: Vec<PersonalModelChoice<false>>,
    /// Orders approved here for particular projects, not loaded from a repository.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    projects: Vec<PersonalModelProject>,
}

#[derive(Clone, Debug, Deserialize, Serialize, JsonSchema)]
#[serde(deny_unknown_fields)]
struct PersonalModelProject {
    #[schemars(pattern(ID_PATTERN))]
    project_id: String,
    choices: Vec<PersonalModelChoice<true>>,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct PersonalModelChoice<const PROJECT: bool> {
    consumer: String,
    order: Vec<PersonalOrderItem>,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(untagged)]
enum PersonalOrderItem {
    Model(PersonalNamedModel),
    Chat(PersonalChatModel),
}

#[derive(Clone, Debug, Deserialize, Serialize, JsonSchema)]
#[serde(deny_unknown_fields)]
struct PersonalNamedModel {
    /// The app's provider/model name. The model ID may contain further slashes.
    #[schemars(pattern(MODEL_PATTERN))]
    model: String,
    /// The app's own effort name, if specified.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schemars(with = "String", pattern(ID_PATTERN))]
    effort: Option<String>,
}

#[derive(Clone, Debug, Deserialize, Serialize, JsonSchema)]
#[serde(deny_unknown_fields)]
struct PersonalChatModel {
    /// Use the chat's own model at this place in a summary order.
    #[schemars(schema_with = "true_schema")]
    chat_model: bool,
}

fn true_schema(_: &mut SchemaGenerator) -> Schema {
    schemars::json_schema!({"type": "boolean", "const": true})
}

impl<const PROJECT: bool> JsonSchema for PersonalModelChoice<PROJECT> {
    fn schema_name() -> Cow<'static, str> {
        if PROJECT {
            "PersonalProjectModelChoice".into()
        } else {
            "PersonalModelChoice".into()
        }
    }

    fn json_schema(generator: &mut SchemaGenerator) -> Schema {
        let model = generator.subschema_for::<PersonalNamedModel>();
        let chat = generator.subschema_for::<PersonalChatModel>();
        let choice = |consumer: Value, items: Value, require_entry: bool| {
            let mut order = json!({"type": "array", "items": items});
            if require_entry {
                order["minItems"] = json!(1);
            }
            json!({
                "type": "object",
                "additionalProperties": false,
                "required": ["consumer", "order"],
                "properties": {
                    "consumer": consumer,
                    "order": order
                }
            })
        };
        schemars::json_schema!({
            "oneOf": [
                choice(json!({"type": "string", "const": SUMMARY}), json!({"oneOf": [model, chat]}), !PROJECT),
                choice(json!({"type": "string", "const": DREAM}), json!(model), !PROJECT),
                choice(json!({"type": "string", "pattern": NIGHTLY_PATTERN}), model.to_value(), false)
            ]
        })
    }
}

pub(super) fn declare_schema(schema: &mut Value) {
    let mut field = schemars::schema_for!(Vec<PersonalModelProfile>).to_value();
    let object = field.as_object_mut().unwrap();
    object.remove("$schema");
    let defs = object.remove("$defs").unwrap();
    let existing = schema["$defs"].as_object_mut().unwrap();
    for (name, def) in defs.as_object().unwrap() {
        assert!(
            existing.insert(name.clone(), def.clone()).is_none(),
            "duplicate settings definition {name}"
        );
    }
    // Managed settings require alternative object shapes to share a field
    // identifying the variant. Validate these records as JSON instead, so the
    // person's model orders need no extra field.
    field["x-ck-kind"] = json!("json");
    field["x-ck-layers"] = json!(["user"]);
    field["x-ck-apply"] = json!("live");
    field["x-ck-required"] = json!(false);
    field["x-ck-level"] = json!("advanced");
    field["title"] = json!("Personal model orders");
    field["description"] = json!("Models to use for Magic Context summaries and nightly work, by app profile on this computer.");
    schema["properties"]["personal_models"] = field;
}

fn is_id(value: &str) -> bool {
    !value.is_empty() && !value.chars().any(|c| c.is_whitespace() || c.is_control())
}

#[derive(Clone, Copy)]
enum Consumer<'a> {
    Summary,
    Dream,
    Task(&'a str),
}

impl<'a> Consumer<'a> {
    fn parse(name: &'a str) -> Option<Self> {
        match name {
            SUMMARY => Some(Self::Summary),
            DREAM => Some(Self::Dream),
            _ => name
                .strip_prefix(DREAM_PREFIX)
                .filter(|task| task.split('.').all(is_id))
                .map(Self::Task),
        }
    }
}

pub(super) fn validate(profiles: &[PersonalModelProfile]) -> Result<(), String> {
    let mut keys = HashSet::new();
    for (index, profile) in profiles.iter().enumerate() {
        let path = format!("/personal_models/{index}");
        if !is_id(&profile.profile_id) {
            return Err(format!("{path}/profile_id: expected a nonempty ID without whitespace or control characters"));
        }
        if !keys.insert((profile.harness, profile.profile_id.as_str())) {
            return Err(format!("{path}: duplicate harness and profile_id"));
        }
        validate_choices(&profile.choices, &path)?;
        let mut projects = HashSet::new();
        for (index, project) in profile.projects.iter().enumerate() {
            let path = format!("{path}/projects/{index}");
            if !is_id(&project.project_id) {
                return Err(format!("{path}/project_id: expected a nonempty ID without whitespace or control characters"));
            }
            if !projects.insert(project.project_id.as_str()) {
                return Err(format!("{path}/project_id: duplicate project ID"));
            }
            validate_choices(&project.choices, &path)?;
        }
    }
    Ok(())
}

fn validate_choices<const PROJECT: bool>(
    choices: &[PersonalModelChoice<PROJECT>],
    path: &str,
) -> Result<(), String> {
    let mut consumers = HashSet::new();
    for (index, choice) in choices.iter().enumerate() {
        let path = format!("{path}/choices/{index}");
        let consumer = Consumer::parse(&choice.consumer).ok_or_else(|| {
            format!("{path}/consumer: expected magic-context.summary, magic-context.dream or a dotted nightly task")
        })?;
        if !consumers.insert(choice.consumer.as_str()) {
            return Err(format!("{path}/consumer: duplicate consumer"));
        }
        if !PROJECT && !matches!(consumer, Consumer::Task(_)) && choice.order.is_empty() {
            return Err(format!("{path}/order: expected at least one entry"));
        }
        for (index, item) in choice.order.iter().enumerate() {
            match item {
                PersonalOrderItem::Model(model) => {
                    if model.parts().is_none() {
                        return Err(format!("{path}/order/{index}/model: expected provider/model without whitespace or control characters"));
                    }
                    if model.effort.as_deref().is_some_and(|effort| !is_id(effort)) {
                        return Err(format!("{path}/order/{index}/effort: expected a nonempty effort without whitespace or control characters"));
                    }
                }
                PersonalOrderItem::Chat(chat) => {
                    if !chat.chat_model || !matches!(consumer, Consumer::Summary) {
                        return Err(format!("{path}/order/{index}/chat_model: only summaries may use chat_model: true"));
                    }
                }
            }
        }
    }
    Ok(())
}

impl PersonalNamedModel {
    fn parts(&self) -> Option<(&str, &str)> {
        self.model
            .split_once('/')
            .filter(|(provider, model)| is_id(provider) && is_id(model))
    }

    fn as_policy(&self) -> ModelChoice<'_> {
        let (provider, model) = self.parts().expect("validated personal model name");
        ModelChoice {
            provider,
            model,
            effort: self.effort.as_deref(),
        }
    }
}

#[derive(Default)]
struct OrderStorage<'a> {
    summary: Option<Vec<SummaryChoice<'a>>>,
    dream: Option<Vec<ModelChoice<'a>>>,
    nightly_tasks: BTreeMap<&'a str, Vec<ModelChoice<'a>>>,
}

impl<'a> OrderStorage<'a> {
    fn from_choices<const PROJECT: bool>(choices: &'a [PersonalModelChoice<PROJECT>]) -> Self {
        let mut orders = Self::default();
        for choice in choices {
            let consumer = Consumer::parse(&choice.consumer).expect("validated personal consumer");
            let models = || {
                choice
                    .order
                    .iter()
                    .map(|item| match item {
                        PersonalOrderItem::Model(model) => model.as_policy(),
                        PersonalOrderItem::Chat(_) => unreachable!("validated nightly order"),
                    })
                    .collect()
            };
            match consumer {
                Consumer::Summary => {
                    orders.summary = Some(
                        choice
                            .order
                            .iter()
                            .map(|item| match item {
                                PersonalOrderItem::Model(model) => {
                                    SummaryChoice::Model(model.as_policy())
                                }
                                PersonalOrderItem::Chat(_) => SummaryChoice::ChatModel,
                            })
                            .collect(),
                    );
                }
                Consumer::Dream => orders.dream = Some(models()),
                Consumer::Task(task) => {
                    orders.nightly_tasks.insert(task, models());
                }
            }
        }
        orders
    }

    fn as_policy(&self) -> ApprovedOrders<'_> {
        ApprovedOrders {
            summary: self.summary.as_deref(),
            dream: self.dream.as_deref(),
            nightly_tasks: self
                .nightly_tasks
                .iter()
                .map(|(&task, order)| (task, order.as_slice()))
                .collect(),
        }
    }
}

/// Keeps the profile and project orders separate so the policy can resolve
/// exact task orders before falling back to the general nightly order.
#[derive(Default)]
pub(crate) struct PersonalOrders<'a> {
    profile: OrderStorage<'a>,
    project: Option<OrderStorage<'a>>,
}

impl PersonalOrders<'_> {
    #[allow(dead_code, reason = "the personal request handler is not wired yet")]
    pub(crate) fn as_policy(&self) -> (ApprovedOrders<'_>, Option<ApprovedOrders<'_>>) {
        (
            self.profile.as_policy(),
            self.project.as_ref().map(OrderStorage::as_policy),
        )
    }
}

pub(super) fn lookup<'a>(
    profiles: &'a [PersonalModelProfile],
    verified_harness: PersonalModelHarness,
    verified_profile_id: &str,
    project_id: Option<&str>,
) -> PersonalOrders<'a> {
    let Some(profile) = profiles.iter().find(|profile| {
        profile.harness == verified_harness && profile.profile_id == verified_profile_id
    }) else {
        return PersonalOrders::default();
    };
    let project = project_id.and_then(|id| {
        profile
            .projects
            .iter()
            .find(|project| project.project_id == id)
    });
    PersonalOrders {
        profile: OrderStorage::from_choices(&profile.choices),
        project: project.map(|project| OrderStorage::from_choices(&project.choices)),
    }
}

#[cfg(test)]
#[path = "personal_models_tests.rs"]
mod tests;
