//! Operator command-line modes and the account-quota dry run.
//! One-shot commands share CLI parsing but do not enter the long-running serving loop.

use std::{ffi::OsString, path::PathBuf};

use crate::{
    account_quota, config_convert, config_overrides, print_manifest, print_manifest_bare,
    quota_consumer::QuotaConsumer, registration_session,
    route_transport::run_route_handler_off_async_workers, routing_cli, routing_clock::now_ms, run,
    shutdown, startup_settings::ModuleConfig, ModuleError, SharedStore, DEFAULT_MODULE_ID,
};

pub(super) async fn async_main(
    shutdown: &shutdown::Shutdown,
    store: &mut Option<SharedStore>,
) -> Result<(), ModuleError> {
    let connection_file_path = match parse_startup_mode(std::env::args_os().skip(1))? {
        StartupMode::Help => {
            print!("{}", help_text());
            return Ok(());
        }
        StartupMode::RoutingHelp(usage) => {
            print!("{usage}");
            return Ok(());
        }
        StartupMode::Routing(command) => return command.run().await,
        StartupMode::ConfigConvert { input, output } => {
            let input = std::fs::read_to_string(input)
                .map_err(|error| ModuleError::Message(error.to_string()))?;
            let converted = config_convert::convert(&input).map_err(ModuleError::Message)?;
            config_overrides::validate_document(&converted).map_err(ModuleError::Message)?;
            std::fs::write(output, converted)
                .map_err(|error| ModuleError::Message(error.to_string()))?;
            return Ok(());
        }
        StartupMode::Version => {
            println!("{}", version_text());
            return Ok(());
        }
        StartupMode::PrintManifest => return print_manifest(),
        StartupMode::Manifest => return print_manifest_bare(),
        StartupMode::CheckConfig => {
            let module_id = crate::startup_settings::module_id_from_env();
            let path = config_overrides::config_path(&module_id).map_err(ModuleError::Message)?;
            let report = config_overrides::check_config_offline(
                &path,
                &module_id,
                Some(&config_overrides::default_store_path()),
            )
            .map_err(ModuleError::Message)?;
            eprintln!("config check passed: {}\n{report}", path.display());
            return Ok(());
        }
        StartupMode::PrintConfigSchema => {
            print!("{}", config_overrides::routing_config_schema());
            return Ok(());
        }
        StartupMode::AccountQuotaDryRun {
            connection_file_path,
            capture_dir,
        } => return account_quota_dry_run(connection_file_path, capture_dir).await,
        StartupMode::Serve {
            connection_file_path,
        } => connection_file_path,
    };
    let registration = registration_session::adopt()?;
    crate::logging::startup_phase("registration handoff checked");
    // Until the launch nonce is read, the daemon's pipe is inheritable. Read
    // it before serving can spawn a child; HELLO uses the cached answer.
    if registration.is_none() {
        let _ = subc_os::launch_nonce();
    }
    crate::logging::startup_phase("launch nonce checked");
    let config = ModuleConfig::from_env(connection_file_path)?;
    let result = run(config, registration, shutdown, store).await;
    shutdown.begin();
    result
}

/// Top-level mode flags. Routing subcommands describe their own options.
pub(super) const KNOWN_OPTIONS: &[&str] = &[
    "--subc",
    "--check-config",
    "--print-manifest",
    "--manifest",
    "--print-config-schema",
    "--account-quota-dry-run",
    "--capture",
    "--version",
    "--help",
    "-h",
];

/// One line for `--version`: the binary name, its package version and the
/// commit it was built from (`-dirty` when built from uncommitted changes).
/// `ck setup` runs every placed program with `--version` and expects exit 0
/// with a name and a version, so printing it reads nothing and connects to
/// nothing.
pub(super) fn version_text() -> String {
    let revision = env!("PREFRONTAL_BUILD_GIT_SHA");
    let commit = if revision == "unknown" {
        "commit unknown".to_owned()
    } else if env!("PREFRONTAL_BUILD_GIT_DIRTY") == "true" {
        format!("{revision}-dirty")
    } else {
        revision.to_owned()
    };
    format!("ck-striatum {} ({commit})", env!("CARGO_PKG_VERSION"))
}

/// Plain usage text for `--help` and `-h`. It names the binary (AI Model
/// Routing, normally started by the CortexKit daemon) and gives each flag a
/// one-line description. Printing it reads nothing, writes nothing and
/// connects to nothing.
pub(super) fn help_text() -> String {
    [
        "ck-striatum: AI Model Routing, normally started by the CortexKit daemon",
        "",
        "Usage:",
        "  ck-striatum --subc <connection-file>",
        "  ck-striatum --check-config",
        "  ck-striatum --print-manifest",
        "  ck-striatum --manifest",
        "  ck-striatum --print-config-schema",
        "  ck-striatum --account-quota-dry-run --subc <connection-file> [--capture <dir>]",
        "  ck-striatum config-convert <input> <output>",
        "  ck-striatum doctor <command>",
        "  ck-striatum fences <command>",
        "  ck-striatum what-if <consumer> [options]",
        "  ck-striatum --version",
        "  ck-striatum --help",
        "",
        "Commands:",
        "  doctor: check routing settings and stores without starting routing.",
        "  fences: manage credential fences.",
        "  what-if: preview routing across an IQ sweep without recording decisions.",
        "",
        "Flags:",
        "  --subc <connection-file> (or --subc=<connection-file>): serve routing over the daemon connection described by the file.",
        "  --check-config: check the routing config file offline and exit.",
        "  --print-manifest: print the module manifest declared in HELLO as JSON and exit.",
        "  --manifest: print only the manifest object HELLO registers (without the --print-manifest wrapper), as JSON, and exit.",
        "  --print-config-schema: print the routing config JSON Schema and exit.",
        "  --account-quota-dry-run: fetch Insula once as an ordinary consumer and print the account views as JSON; writes no store and consults no vault.",
        "  --capture <dir>: with --account-quota-dry-run, save the raw usage reply under <dir>/usage-get-all.json.",
        "  config-convert <input> <output>: convert an old-shape routing config file to the current shape.",
        "  --version: print the program name, version and build commit, and exit.",
        "  -h, --help: print this help and exit.",
    ]
    .join("\n")
        + "\n"
}

#[derive(Debug, PartialEq, Eq)]
pub(super) enum StartupMode {
    Help,
    RoutingHelp(&'static str),
    Routing(routing_cli::Command),
    ConfigConvert {
        input: PathBuf,
        output: PathBuf,
    },
    Version,
    PrintManifest,
    /// The bare `ModuleManifest` HELLO registers, for `ck daemon lint`:
    /// same object as `--print-manifest`'s `manifest` member, no wrapper.
    Manifest,
    CheckConfig,
    PrintConfigSchema,
    /// Read Insula once as an ordinary consumer and print the account views it
    /// would produce. Writes no store and consults no vault.
    AccountQuotaDryRun {
        connection_file_path: PathBuf,
        capture_dir: Option<PathBuf>,
    },
    Serve {
        connection_file_path: PathBuf,
    },
}

/// `--account-quota-dry-run --subc <file> [--capture <dir>]`: fetch Insula's
/// unfiltered reply, optionally save its exact bytes under
/// `<dir>/usage-get-all.json`, and print the account report as JSON.
async fn account_quota_dry_run(
    connection_file_path: PathBuf,
    capture_dir: Option<PathBuf>,
) -> Result<(), ModuleError> {
    let project_root =
        std::env::temp_dir().join(format!("{DEFAULT_MODULE_ID}-account-quota-dry-run"));
    let _ = std::fs::create_dir_all(&project_root);
    let mut consumer = QuotaConsumer::connect(&connection_file_path, &project_root)
        .await
        .map_err(|error| ModuleError::Message(format!("connect to insula: {error}")))?;
    let body = consumer
        .usage_get_raw()
        .await
        .map_err(|error| ModuleError::Message(format!("usage.get: {error}")))?;
    let mut state = account_quota::AccountQuotaState {
        roster_poll: account_quota::RosterPoll::NotConsulted {
            reason: "the dry run does not consult the vault: it runs without routing's reserved principal"
                .into(),
        },
        ..Default::default()
    };
    let received_at_ms = now_ms() as i64;
    if let Some(dir) = capture_dir {
        capture_account_quota_reply(dir, body.clone()).await?;
    }
    account_quota::apply_usage_reply(&mut state, &body, received_at_ms)
        .map_err(ModuleError::Message)?;
    let status = account_quota::status_json(&state, now_ms() as i64);
    println!(
        "{}",
        serde_json::to_string_pretty(&status).map_err(ModuleError::Json)?
    );
    Ok(())
}

pub(super) async fn capture_account_quota_reply(
    dir: PathBuf,
    body: Vec<u8>,
) -> Result<(), ModuleError> {
    // Use the route-handler bridge so filesystem waits cannot stall an async
    // worker, including when the caller uses a current-thread runtime.
    run_route_handler_off_async_workers(async move {
        std::fs::create_dir_all(&dir)
            .and_then(|()| std::fs::write(dir.join("usage-get-all.json"), &body))
            .map_err(|error| ModuleError::Message(format!("capture usage: {error}")))
    })
    .await
}

pub(super) fn parse_startup_mode(
    args: impl IntoIterator<Item = OsString>,
) -> Result<StartupMode, ModuleError> {
    let args = args.into_iter().collect::<Vec<_>>();
    let help = args.iter().any(|arg| arg == "--help" || arg == "-h");
    let config_convert = args.first().is_some_and(|arg| arg == "config-convert");
    // Like help, `--version` answers whatever else is on the line: it is a
    // question about the binary, not a mode that needs its arguments.
    if !help && !config_convert && args.iter().any(|arg| arg == "--version") {
        return Ok(StartupMode::Version);
    }
    if let Some(mode) = routing_cli::parse_command(&args, help) {
        return mode;
    }
    if help {
        return Ok(StartupMode::Help);
    }
    if config_convert {
        return match args.as_slice() {
            [_, input, output] => Ok(StartupMode::ConfigConvert {
                input: PathBuf::from(input),
                output: PathBuf::from(output),
            }),
            _ => Err(ModuleError::Message(format!(
                "usage: {} <input> <output>",
                config_convert::COMMAND
            ))),
        };
    }
    if let Some(command) = args
        .first()
        .filter(|arg| !arg.to_string_lossy().starts_with('-'))
    {
        return Err(ModuleError::Message(format!(
            "unknown subcommand \"{}\"\n\n{}",
            command.to_string_lossy(),
            help_text()
        )));
    }
    if args.iter().any(|arg| arg == "--managed-settings") {
        return Err(ModuleError::Message(
            "--managed-settings has been removed; routing now follows the daemon's config.gate capability"
                .into(),
        ));
    }
    if args.iter().any(|arg| arg == "--check-config") {
        return if args.as_slice() == [OsString::from("--check-config")] {
            Ok(StartupMode::CheckConfig)
        } else {
            Err(ModuleError::Message(
                "--check-config must be used without other arguments".into(),
            ))
        };
    }
    if args.as_slice() == [OsString::from("--print-config-schema")] {
        return Ok(StartupMode::PrintConfigSchema);
    }
    if args.iter().any(|arg| arg == "--print-config-schema") {
        return Err(ModuleError::Message(
            "--print-config-schema must be used without other arguments".into(),
        ));
    }
    if args.as_slice() == [OsString::from("--print-manifest")] {
        return Ok(StartupMode::PrintManifest);
    }
    if args.iter().any(|arg| arg == "--print-manifest") {
        return Err(ModuleError::Message(
            "--print-manifest must be used without other arguments".into(),
        ));
    }
    if args.as_slice() == [OsString::from("--manifest")] {
        return Ok(StartupMode::Manifest);
    }
    if args.iter().any(|arg| arg == "--manifest") {
        return Err(ModuleError::Message(
            "--manifest must be used without other arguments".into(),
        ));
    }
    reject_unknown_options(&args)?;
    if args.iter().any(|arg| arg == "--account-quota-dry-run") {
        let capture_dir = args
            .iter()
            .position(|arg| arg == "--capture")
            .map(|index| {
                args.get(index + 1)
                    .map(PathBuf::from)
                    .ok_or_else(|| ModuleError::Message("--capture requires a directory".into()))
            })
            .transpose()?;
        return parse_subc_arg(args).map(|connection_file_path| StartupMode::AccountQuotaDryRun {
            connection_file_path,
            capture_dir,
        });
    }
    parse_subc_arg(args).map(|connection_file_path| StartupMode::Serve {
        connection_file_path,
    })
}

/// Refuse any dash-prefixed argument the binary does not accept, naming it
/// and printing usage. Values following `--subc` and `--capture` are
/// consumed as values, never mistaken for options; a missing value is still
/// reported by its own flag's error, which names the flag that needs it.
fn reject_unknown_options(args: &[OsString]) -> Result<(), ModuleError> {
    let mut index = 0;
    while index < args.len() {
        let arg = &args[index];
        if arg == "--subc" || arg == "--capture" {
            index += 2;
            continue;
        }
        if KNOWN_OPTIONS.iter().any(|known| arg == *known)
            || arg.to_str().is_some_and(|text| text.starts_with("--subc="))
        {
            index += 1;
            continue;
        }
        if arg.to_string_lossy().starts_with('-') {
            return Err(ModuleError::Message(format!(
                "unknown option \"{}\"\n\n{}",
                arg.to_string_lossy(),
                help_text()
            )));
        }
        index += 1;
    }
    Ok(())
}

fn parse_subc_arg(args: impl IntoIterator<Item = OsString>) -> Result<PathBuf, ModuleError> {
    let mut args = args.into_iter();
    while let Some(arg) = args.next() {
        if arg == "--subc" {
            let value = args
                .next()
                .ok_or_else(|| ModuleError::Message("--subc requires a value".into()))?;
            return Ok(PathBuf::from(value));
        }
        if let Some(raw) = arg.to_str().and_then(|a| a.strip_prefix("--subc=")) {
            if raw.is_empty() {
                return Err(ModuleError::Message("--subc= requires a value".into()));
            }
            return Ok(PathBuf::from(raw));
        }
    }
    Err(ModuleError::Message(
        "missing required --subc <connection-file> argument".into(),
    ))
}
