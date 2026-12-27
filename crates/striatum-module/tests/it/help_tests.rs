//! `--help` and `-h` print usage; unknown options are refused by name.
//!
//! Help is a pure one-shot mode: it prints to stdout, exits 0, and neither
//! reads config nor connects to the daemon, even combined with a mode flag.
//! Option errors print as plain text, never as Rust `Debug`.

use std::path::Path;
use std::process::{Command, Output};

use subc_protocol::SUBC_MODULE_ID_ENV;

/// Every flag `operator_commands::KNOWN_OPTIONS` accepts, plus the
/// offline positional modes: `--help` must describe all of them, so a
/// mode added without help text fails `help_lists_every_flag`.
const KNOWN_FLAGS: &[&str] = &[
    "--subc",
    "--check-config",
    "--print-manifest",
    "--print-config-schema",
    "--account-quota-dry-run",
    "--capture",
    "--manifest",
    "--version",
    "--help",
    "-h",
    "doctor <command>",
];

fn run(args: &[&str]) -> Output {
    let binary =
        cortexkit_test_support::stage_test_binary(Path::new(env!("CARGO_BIN_EXE_ck-striatum")));
    let mut command = Command::new(&binary);
    // `--manifest` derives the module id from the environment: drop the
    // override so the assertion below reads the default `striatum`.
    command.env_remove(SUBC_MODULE_ID_ENV);
    command.args(args).output().unwrap()
}

fn help_stdout(args: &[&str]) -> String {
    let output = run(args);
    assert!(output.status.success(), "{output:?}");
    assert!(output.stderr.is_empty(), "{output:?}");
    String::from_utf8(output.stdout).unwrap()
}

#[test]
fn help_lists_every_flag() {
    for args in [["--help"], ["-h"]] {
        let text = help_stdout(&args);
        assert!(text.contains("AI Model Routing"), "{text}");
        assert!(text.contains("daemon"), "{text}");
        for flag in KNOWN_FLAGS {
            assert!(text.contains(flag), "--help must describe {flag}:\n{text}");
        }
    }
}

#[test]
fn check_config_help_prints_the_help() {
    let text = help_stdout(&["--check-config", "--help"]);
    for flag in KNOWN_FLAGS {
        assert!(text.contains(flag), "{text}");
    }
}

#[test]
fn operator_subcommand_help_prints_scoped_usage() {
    let top = help_stdout(&["--help"]);
    assert!(top.contains("ck-striatum fences <command>"), "{top}");
    assert!(top.contains("ck-striatum what-if <consumer>"), "{top}");
    println!("{top}");

    for (args, usage, options) in [
        (
            &["fences", "--help"][..],
            "ck-striatum fences <command>",
            &["clear:"][..],
        ),
        (
            &["fences", "clear", "--help"][..],
            "ck-striatum fences clear <credential-id>",
            &["--model", "--json", "--module"][..],
        ),
        (
            &["what-if", "--help"][..],
            "ck-striatum what-if <consumer>",
            &[
                "--iq",
                "--eq",
                "--runner",
                "--params",
                "--json",
                "--module",
                "docs/route-what-if.md",
                r#"preview a media task: --params '{"kind":"image"}'"#,
            ][..],
        ),
    ] {
        let text = help_stdout(args);
        assert!(text.starts_with(&format!("Usage: {usage}")), "{text}");
        for option in options {
            assert!(text.contains(option), "{text}");
        }
        println!("{text}");
    }
}

#[test]
fn operator_subcommand_errors_name_the_problem_and_show_usage() {
    for (args, expected, usage) in [
        (
            &["unknown-command"][..],
            r#"unknown subcommand "unknown-command""#,
            "Usage:",
        ),
        (
            &["fences", "unknown-command"][..],
            r#"unknown subcommand "unknown-command""#,
            "Usage: ck-striatum fences <command>",
        ),
        (
            &["fences", "clear", "--bogus"][..],
            r#"unknown option "--bogus""#,
            "Usage: ck-striatum fences clear",
        ),
        (
            &["fences", "clear"][..],
            "missing required <credential-id>",
            "Usage: ck-striatum fences clear",
        ),
        (
            &["fences", "clear", "apikey:test", "--model", "p/m"][..],
            "give either <credential-id> or --model, not both",
            "Usage: ck-striatum fences clear",
        ),
        (
            &["what-if", "summary", "--bogus"][..],
            r#"unknown option "--bogus""#,
            "Usage: ck-striatum what-if",
        ),
    ] {
        let output = run(args);
        assert!(!output.status.success(), "{args:?}: {output:?}");
        assert!(output.stdout.is_empty(), "{args:?}: {output:?}");
        let message = String::from_utf8(output.stderr).unwrap();
        assert!(message.starts_with(expected), "{args:?}: {message}");
        assert!(message.contains(usage), "{args:?}: {message}");
    }
}

#[test]
fn manifest_prints_the_registered_manifest_object() {
    let output = run(&["--manifest"]);
    assert!(output.status.success(), "{output:?}");
    assert!(output.stderr.is_empty(), "{output:?}");
    let manifest: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(manifest["module_id"], "striatum");
    assert_eq!(manifest["module_name"], "Striatum");
    let provides = manifest["capabilities"]["provides"].as_array().unwrap();
    for announced in ["doctor/v1", "route-settings-page/v1"] {
        assert!(provides.iter().any(|id| id == announced), "{announced}");
    }
    // The same object HELLO registers: `--print-manifest` wraps it in a
    // `manifest` member, `--manifest` prints it bare.
    let wrapped = run(&["--print-manifest"]);
    assert!(wrapped.status.success(), "{wrapped:?}");
    let wrapped: serde_json::Value = serde_json::from_slice(&wrapped.stdout).unwrap();
    assert_eq!(wrapped["manifest"], manifest);
}

#[test]
fn unknown_option_is_refused_by_name() {
    let output = run(&["--bogus"]);
    assert!(!output.status.success(), "{output:?}");
    let message = String::from_utf8(output.stderr).unwrap();
    assert!(message.contains(r#"unknown option "--bogus""#), "{message}");
    assert!(message.contains("--help"), "{message}");
    assert!(
        !message.contains("Message("),
        "option errors print as plain text: {message}"
    );
}

#[test]
fn missing_values_name_their_flag() {
    for (args, flag) in [
        (["--subc"].as_slice(), "--subc requires a value"),
        (
            [
                "--account-quota-dry-run",
                "--subc",
                "connection.json",
                "--capture",
            ]
            .as_slice(),
            "--capture requires a directory",
        ),
    ] {
        let output = run(args);
        assert!(!output.status.success(), "{args:?}: {output:?}");
        let message = String::from_utf8(output.stderr).unwrap();
        assert!(message.contains(flag), "{args:?}: {message}");
        assert!(
            !message.contains("Message("),
            "option errors print as plain text: {message}"
        );
    }
}

#[test]
fn version_prints_name_and_version_offline() {
    // `ck setup` runs every placed program with `--version` alone, with no
    // connection file, and needs exit 0 plus a name and a version.
    let output = run(&["--version"]);
    assert!(output.status.success(), "{output:?}");
    assert!(output.stderr.is_empty(), "{output:?}");
    let text = String::from_utf8(output.stdout).unwrap();
    assert!(
        text.starts_with(&format!("ck-striatum {} (", env!("CARGO_PKG_VERSION"))),
        "{text}"
    );
    assert_eq!(text.lines().count(), 1, "{text}");
}

#[test]
fn ck_domain_probe_prints_one_headline_offline() {
    // `ck` finds `ck striatum ...` by running every `ck-<name>` once as
    // `ck-<name> --ck-domain`: a one-line headline on stdout and exit 0 make
    // it a command domain. Without the answer `ck striatum --help` is refused
    // as a module name. The probe runs with no connection file or settings.
    let output = run(&["--ck-domain"]);
    assert!(output.status.success(), "{output:?}");
    assert!(output.stderr.is_empty(), "{output:?}");
    let text = String::from_utf8(output.stdout).unwrap();
    assert_eq!(text.lines().count(), 1, "{text}");
    assert!(text.contains("AI Model Routing"), "{text}");
}

#[test]
fn causes_probe_prints_canonical_definitions_offline() {
    let binary =
        cortexkit_test_support::stage_test_binary(Path::new(env!("CARGO_BIN_EXE_ck-striatum")));
    let home = cortexkit_test_support::ScratchDir::new("causes-probe");
    let config = home.join("config/cortexkit");
    std::fs::create_dir_all(&config).unwrap();
    std::fs::write(config.join("striatum.jsonc"), "{ invalid").unwrap();

    let run = |missing_home: bool| {
        let mut command = cortexkit_test_support::fenced_command(&binary, &home);
        command
            .current_dir(home.path())
            .env("XDG_CONFIG_HOME", home.join("config"))
            .env("APPDATA", home.join("config"))
            .env("HOME", home.path())
            .env("USERPROFILE", home.path());
        if missing_home {
            for name in ["XDG_CONFIG_HOME", "APPDATA", "HOME", "USERPROFILE"] {
                command.env_remove(name);
            }
        }
        let output = command.arg("--causes").output().unwrap();
        assert!(output.status.success(), "{output:?}");
        assert!(output.stderr.is_empty(), "{output:?}");
        output.stdout
    };

    let bytes = run(true);
    assert_eq!(bytes, run(false));
    let list = cortexkit_causes::CauseList::parse(&bytes).unwrap();
    assert_eq!(list.owner, "striatum");
    assert_eq!(bytes, list.to_json().as_bytes());

    let trial = cortexkit_causes::CauseList::parse(include_bytes!(
        "../../src/routing_v1/budget/spending-causes.json"
    ))
    .unwrap();
    for definition in trial.causes {
        assert!(list.causes.contains(&definition), "{definition:?}");
    }
}
