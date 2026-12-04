//! `--help` and `-h` print usage; unknown options are refused by name.
//!
//! Help is a pure one-shot mode: it prints to stdout, exits 0, and neither
//! reads config nor connects to the daemon, even combined with a mode flag.
//! Option errors print as plain text, never as Rust `Debug`.

use std::path::Path;
use std::process::{Command, Output};

/// Every flag `operator_commands::KNOWN_OPTIONS` accepts, plus the
/// `config-convert` positional mode: `--help` must describe all of them, so a
/// flag added without help text fails `help_lists_every_flag`.
const KNOWN_FLAGS: &[&str] = &[
    "--subc",
    "--check-config",
    "--print-manifest",
    "--print-config-schema",
    "--account-quota-dry-run",
    "--capture",
    "--help",
    "-h",
    "config-convert",
];

fn run(args: &[&str]) -> Output {
    let binary =
        cortexkit_test_support::stage_test_binary(Path::new(env!("CARGO_BIN_EXE_ck-striatum")));
    Command::new(&binary).args(args).output().unwrap()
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
