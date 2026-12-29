//! Shell commands for routing's operator-only management operations.

use std::{collections::HashSet, ffi::OsString, time::Duration};

use cortexkit_cli_output::outln;
use serde::Deserialize;
use serde_json::{json, Map, Value};
use subc_client_rs::{discover, CallError, CallOptions, ConsumerOptions, SubcConsumer};
use subc_protocol::{BindIdentity, RouteTarget};

use crate::{
    cli_output, operator_commands::StartupMode, startup_settings::module_id_from_env, ModuleError,
    ROUTE_CLEAR_COOLDOWN_OP, ROUTE_CLEAR_CREDENTIAL_FENCES_OP, ROUTE_WHAT_IF_OP,
};

const FENCES_USAGE: &str = "Usage: ck-striatum fences <command>\n\
    \nCommands:\n  clear: have routing use a blocked login or model again.\n\
    \nUse ck-striatum fences clear --help for options.\n";

const CLEAR_USAGE: &str = "Usage: ck-striatum fences clear <credential-id> [options]\n\
    \x20      ck-striatum fences clear --model <provider/model> [options]\n\
    \nOptions:\n\
    \x20 --model <provider/model>  Let routing choose this model again: lift its pauses and\n\
    \x20                           a runner's report that it is retired.\n\
    \x20 --module <id>             Target module (default: SUBC_MODULE_ID or striatum).\n\
    \x20 --json                    Print the result object as JSON.\n\
    \x20 -h, --help                Print this help and exit.\n";

const WHAT_IF_USAGE: &str = "Usage: ck-striatum what-if <consumer> [options]\n\
    \nOptions:\n\
    \x20 --iq <N>                Evaluate this IQ (repeatable; default: 0 to 100 in steps of 10).\n\
    \x20 --eq <N>                Set EQ demand for the sweep.\n\
    \x20 --runner <module>       Limit the sweep to this runner.\n\
    \x20 --params <json-object>  Add advanced params: policy_patch, pricing_patch,\n\
    \x20                         runner_declarations, head_choices, workloads, and panel.\n\
    \x20                         See docs/route-what-if.md; panel results require --json.\n\
    \x20                         Add kind to preview a media task: --params '{\"kind\":\"image\"}'.\n\
    \x20 --module <id>           Target module (default: SUBC_MODULE_ID or striatum).\n\
    \x20 --json                  Print the result object as JSON.\n\
    \x20 -h, --help              Print this help and exit.\n";

#[derive(Debug, PartialEq, Eq)]
pub(super) struct Command {
    module: Option<String>,
    json: bool,
    request: Request,
}

#[derive(Debug, PartialEq, Eq)]
enum Request {
    ClearFences(String),
    ClearModel(String),
    WhatIf(Map<String, Value>),
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Operation {
    ClearFences,
    WhatIf,
}

pub(super) fn parse_command(
    args: &[OsString],
    help: bool,
) -> Option<Result<StartupMode, ModuleError>> {
    let (json, args) = consume_json_prefix(args);
    let (command, args) = args.split_first()?;
    if command == "what-if" {
        return Some(parse_leaf(
            Operation::WhatIf,
            WHAT_IF_USAGE,
            args,
            json,
            help,
        ));
    }
    if command != "fences" {
        return None;
    }
    let (nested_json, args) = consume_json_prefix(args);
    Some(match args.split_first() {
        Some((clear, args)) if clear == "clear" => parse_leaf(
            Operation::ClearFences,
            CLEAR_USAGE,
            args,
            json || nested_json,
            help,
        ),
        _ if help => Ok(StartupMode::RoutingHelp(FENCES_USAGE)),
        Some((arg, _)) => {
            let arg = arg.to_string_lossy();
            let kind = if arg.starts_with('-') {
                "option"
            } else {
                "subcommand"
            };
            Err(usage_error(FENCES_USAGE, format!("unknown {kind} {arg:?}")))
        }
        None => Err(usage_error(FENCES_USAGE, "missing fences subcommand")),
    })
}

fn consume_json_prefix(args: &[OsString]) -> (bool, &[OsString]) {
    let count = args.iter().take_while(|arg| *arg == "--json").count();
    (count != 0, &args[count..])
}

fn parse_leaf(
    operation: Operation,
    usage: &'static str,
    args: &[OsString],
    mut json: bool,
    help: bool,
) -> Result<StartupMode, ModuleError> {
    if help {
        return Ok(StartupMode::RoutingHelp(usage));
    }
    let mut args = args.iter();
    let mut positional = None;
    let mut module = None;
    let mut iqs = Vec::new();
    let mut eq = None;
    let mut runner = None;
    let mut model = None;
    let mut advanced = None;
    let mut given = HashSet::new();
    while let Some(arg) = args.next() {
        let flag = arg
            .to_str()
            .ok_or_else(|| usage_error(usage, "arguments must be UTF-8"))?;
        // Only the IQ levels are a list. For any other option, one of the two
        // values would be dropped without a word.
        if flag.starts_with('-') && flag != "--iq" && !given.insert(flag) {
            return Err(usage_error(
                usage,
                format!("{flag} may only be specified once"),
            ));
        }
        let mut value = || {
            args.next()
                .and_then(|arg| arg.to_str())
                .filter(|value| !value.is_empty() && !value.starts_with("--"))
                .ok_or_else(|| usage_error(usage, format!("{flag} requires a value")))
        };
        match flag {
            "--json" => json = true,
            "--module" => module = Some(value()?.to_owned()),
            "--model" if operation == Operation::ClearFences => model = Some(value()?),
            "--iq" if operation == Operation::WhatIf => iqs.push(number(usage, flag, value()?)?),
            "--eq" if operation == Operation::WhatIf => eq = Some(number(usage, flag, value()?)?),
            "--runner" if operation == Operation::WhatIf => runner = Some(value()?),
            "--params" if operation == Operation::WhatIf => {
                advanced = Some(
                    serde_json::from_str::<Map<String, Value>>(value()?).map_err(|error| {
                        usage_error(usage, format!("--params requires a JSON object: {error}"))
                    })?,
                );
            }
            option if option.starts_with('-') => {
                return Err(usage_error(usage, format!("unknown option {option:?}")));
            }
            value if positional.is_none() => positional = Some(value),
            extra => return Err(usage_error(usage, format!("unexpected argument {extra:?}"))),
        }
    }

    let request = match operation {
        Operation::ClearFences => match (positional, model) {
            (Some(_), Some(_)) => {
                return Err(usage_error(
                    usage,
                    "give either <credential-id> or --model, not both",
                ))
            }
            (None, Some(model)) => Request::ClearModel(model.to_owned()),
            (credential, None) => {
                Request::ClearFences(required(usage, credential, "<credential-id>")?.to_owned())
            }
        },
        Operation::WhatIf => {
            let consumer = required(usage, positional, "<consumer>")?;
            let mut params = advanced.unwrap_or_default();
            set_param(
                usage,
                &mut params,
                "consumer",
                "<consumer>",
                json!(consumer),
            )?;
            if !iqs.is_empty() {
                set_param(usage, &mut params, "iqs", "--iq", json!(iqs))?;
            }
            if let Some(eq) = eq {
                set_param(usage, &mut params, "eq", "--eq", json!(eq))?;
            }
            if let Some(runner) = runner {
                set_param(usage, &mut params, "runner", "--runner", json!(runner))?;
            }
            if params.contains_key("kind") {
                // Routing requires both members. A preview starts no job, so
                // assume the least restricted one unless --params says more.
                params.entry("requirements").or_insert_with(|| json!({}));
                params
                    .entry("privacy")
                    .or_insert_with(|| json!("remote_allowed"));
            } else {
                params
                    .entry("iqs")
                    .or_insert_with(|| json!((0..=100).step_by(10).collect::<Vec<_>>()));
            }
            Request::WhatIf(params)
        }
    };
    Ok(StartupMode::Routing(Command {
        module,
        json,
        request,
    }))
}

fn required<'a>(usage: &str, value: Option<&'a str>, name: &str) -> Result<&'a str, ModuleError> {
    value
        .filter(|value| !value.trim().is_empty())
        .ok_or_else(|| usage_error(usage, format!("missing required {name}")))
}

fn number(usage: &str, flag: &str, value: &str) -> Result<f64, ModuleError> {
    value
        .parse::<f64>()
        .ok()
        .filter(|value| value.is_finite())
        .ok_or_else(|| {
            usage_error(
                usage,
                format!("{flag} requires a finite number, got {value:?}"),
            )
        })
}

fn set_param(
    usage: &str,
    params: &mut Map<String, Value>,
    key: &str,
    flag: &str,
    value: Value,
) -> Result<(), ModuleError> {
    if params.contains_key(key) {
        return Err(usage_error(
            usage,
            format!("--params member {key:?} conflicts with {flag}"),
        ));
    }
    params.insert(key.to_owned(), value);
    Ok(())
}

fn usage_error(usage: &str, message: impl std::fmt::Display) -> ModuleError {
    ModuleError::Message(format!("{message}\n\n{usage}"))
}

impl Command {
    pub(super) async fn run(self) -> Result<(), ModuleError> {
        let request = self.request_body()?;
        let module_id = self.module.clone().unwrap_or_else(module_id_from_env);
        let connection = discover(None)
            .map_err(|error| ModuleError::Message(format!("discover daemon connection: {error}")))?
            .path;
        let consumer = SubcConsumer::connect(&connection, ConsumerOptions::default())
            .await
            .map_err(|error| {
                ModuleError::Message(format!("connect through {}: {error}", connection.display()))
            })?;
        let response = consumer
            .call(
                RouteTarget::ManagementSurface { module_id },
                BindIdentity::new("ck-striatum", format!("ck-striatum-{}", std::process::id())),
                request,
                CallOptions {
                    timeout: Duration::from_secs(60),
                    ..CallOptions::default()
                },
            )
            .await;
        consumer.close().await;
        let output = self.render_reply(&response.map_err(format_call_error)?)?;
        if !output.is_empty() {
            if self.json || !matches!(self.request, Request::WhatIf(_)) {
                return cli_output::required_line(output);
            }
            outln!("{output}");
        }
        Ok(())
    }

    pub(super) fn request_body(&self) -> Result<Vec<u8>, ModuleError> {
        let (method, params) = match &self.request {
            Request::ClearFences(credential) => (
                ROUTE_CLEAR_CREDENTIAL_FENCES_OP,
                json!({"credentialId": credential}),
            ),
            Request::ClearModel(model) => (ROUTE_CLEAR_COOLDOWN_OP, json!({"routeKey": model})),
            Request::WhatIf(params) => (ROUTE_WHAT_IF_OP, json!(params)),
        };
        serde_json::to_vec(&json!({"method": method, "params": params})).map_err(ModuleError::Json)
    }

    pub(super) fn render_reply(&self, body: &[u8]) -> Result<String, ModuleError> {
        let body: Value = serde_json::from_slice(body).map_err(ModuleError::Json)?;
        let result = body
            .get("result")
            .filter(|result| result.is_object())
            .ok_or_else(|| {
                ModuleError::Message("routing reply did not contain a result object".into())
            })?;
        if self.json {
            return serde_json::to_string(result).map_err(ModuleError::Json);
        }
        match &self.request {
            Request::ClearFences(_) => render_cleared_login(result),
            Request::ClearModel(_) => render_cleared_model(result),
            Request::WhatIf(params) if params.contains_key("kind") => render_media(result),
            Request::WhatIf(_) => render_sweep(result),
        }
    }
}

pub(super) fn format_call_error(error: CallError) -> ModuleError {
    match error {
        CallError::Module(body) => {
            let hint = if body.code == "not_permitted" {
                "\nRun this command from your own shell on this computer."
            } else {
                ""
            };
            ModuleError::Message(format!("{}: {}{hint}", body.code, body.message))
        }
        other => ModuleError::Message(format!("subc_call_failed: {other}")),
    }
}

fn render_cleared_login(result: &Value) -> Result<String, ModuleError> {
    #[derive(Deserialize)]
    #[serde(rename_all = "camelCase")]
    struct Block {
        provider_id: String,
        model: Option<String>,
        reason: String,
    }

    #[derive(Deserialize)]
    #[serde(rename_all = "camelCase")]
    struct Login {
        credential_id: String,
        listed: Option<bool>,
        cleared: Vec<Block>,
    }

    let login = Login::deserialize(result).map_err(ModuleError::Json)?;
    let name = &login.credential_id;
    let mut lines = Vec::new();
    if login.listed == Some(false) {
        lines.push(format!("The vault lists no login named {name}."));
    }
    lines.push(if login.cleared.is_empty() {
        format!("Nothing was blocked on {name}.")
    } else {
        format!("These blocks on {name} were cleared:")
    });
    lines.extend(login.cleared.iter().map(|block| match &block.model {
        Some(model) => format!("- {}/{model}: {}", block.provider_id, block.reason),
        None => format!("- {}: {}", block.provider_id, block.reason),
    }));
    Ok(lines.join("\n"))
}

/// The reply doesn't say whether anything was blocked, only that nothing is
/// now.
fn render_cleared_model(result: &Value) -> Result<String, ModuleError> {
    #[derive(Deserialize)]
    #[serde(rename_all = "camelCase")]
    struct Cleared {
        route_key: String,
    }

    let reply = Cleared::deserialize(result).map_err(ModuleError::Json)?;
    Ok(format!("cleared: {}", reply.route_key))
}

#[derive(Deserialize)]
struct Refusal {
    code: String,
}

fn no_pick(refusal: Option<&Refusal>) -> String {
    refusal.map_or_else(
        || "no pick".into(),
        |refusal| format!("no pick ({})", refusal.code),
    )
}

fn render_media(result: &Value) -> Result<String, ModuleError> {
    #[derive(Deserialize)]
    struct Pick {
        route: String,
        grade: Option<f64>,
        cost_usd: Option<f64>,
    }

    #[derive(Deserialize)]
    struct Row {
        iq: Option<f64>,
        pick: Option<Pick>,
        refusal: Option<Refusal>,
    }

    #[derive(Deserialize)]
    struct MediaResult {
        results: Vec<Row>,
    }

    let known = |value: Option<f64>| value.map_or_else(|| "-".into(), |value| value.to_string());
    let reply = MediaResult::deserialize(result).map_err(ModuleError::Json)?;
    Ok(reply
        .results
        .iter()
        .map(|row| {
            // Neither the request nor the task's settings need to set a level.
            let level = row
                .iq
                .map_or_else(|| "No IQ level".into(), |iq| format!("IQ {iq}"));
            let pick = match &row.pick {
                Some(pick) => format!(
                    "{} grade={} cost-usd={}",
                    pick.route,
                    known(pick.grade),
                    known(pick.cost_usd)
                ),
                None => no_pick(row.refusal.as_ref()),
            };
            format!("{level}: {pick}")
        })
        .collect::<Vec<_>>()
        .join("\n"))
}

fn render_sweep(result: &Value) -> Result<String, ModuleError> {
    #[derive(Deserialize)]
    struct Pick {
        route: String,
        variant: Option<String>,
    }

    #[derive(Deserialize)]
    struct Row {
        iq: f64,
        pick: Option<Pick>,
        refusal: Option<Refusal>,
    }

    #[derive(Deserialize)]
    struct SweepResult {
        results: Vec<Row>,
    }

    let reply = SweepResult::deserialize(result).map_err(ModuleError::Json)?;
    Ok(reply
        .results
        .iter()
        .map(|row| match &row.pick {
            // The IQ preview does not bind an account or report a service tier.
            Some(pick) => format!(
                "IQ {}: {} effort={} tier=- account-class=-",
                row.iq,
                pick.route,
                pick.variant.as_deref().unwrap_or("-")
            ),
            None => format!("IQ {}: {}", row.iq, no_pick(row.refusal.as_ref())),
        })
        .collect::<Vec<_>>()
        .join("\n"))
}
