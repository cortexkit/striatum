use std::{
    fs, io,
    path::Path,
    process::{Command, Stdio},
};

use cortexkit_test_support::{fenced_command, stage_test_binary, ScratchDir};

fn cli(home: &ScratchDir, args: &[&str]) -> Command {
    let binary = stage_test_binary(Path::new(env!("CARGO_BIN_EXE_ck-striatum")));
    let mut command = fenced_command(binary, home.path());
    command.args(args);
    command
}

fn without_reader() -> Stdio {
    // Drop the read end before spawning, so even the first write gets EPIPE.
    let (reader, writer) = io::pipe().unwrap();
    drop(reader);
    writer.into()
}

#[test]
fn help_and_version_succeed_with_stdout_closed_before_the_first_byte() {
    let home = ScratchDir::new("closed-pipe-help");
    for (args, prefix) in [
        (&["--help"][..], "ck-striatum: AI Model Routing"),
        (&["-h"][..], "ck-striatum: AI Model Routing"),
        (&["--version"][..], "ck-striatum "),
        (&["what-if", "--help"][..], "Usage: ck-striatum what-if"),
    ] {
        let open = cli(&home, args).output().unwrap();
        assert_eq!(open.status.code(), Some(0), "{args:?}: {open:?}");
        assert!(open.stdout.starts_with(prefix.as_bytes()), "{open:?}");
        assert!(open.stdout.ends_with(b"\n"), "{open:?}");

        let closed = cli(&home, args).stdout(without_reader()).output().unwrap();
        assert_eq!(closed.status, open.status, "{args:?}: {closed:?}");
        assert!(closed.stderr.is_empty(), "{args:?}: {closed:?}");
    }
}

#[test]
fn doctor_help_succeeds_but_doctor_manifest_fails_with_stdout_closed() {
    let home = ScratchDir::new("closed-pipe-doctor");
    for (args, status) in [
        (&["doctor", "--help"][..], 0),
        (&["doctor", "check", "-h"][..], 0),
        (&["doctor", "manifest"][..], 1),
    ] {
        let open = cli(&home, args).output().unwrap();
        assert_eq!(open.status.code(), Some(0), "{args:?}: {open:?}");
        if status == 0 {
            assert!(open.stdout.starts_with(b"Usage: "), "{open:?}");
        } else {
            assert_eq!(open.stdout, include_bytes!("../../doctor-manifest.json"));
        }

        let closed = cli(&home, args).stdout(without_reader()).output().unwrap();
        assert_eq!(closed.status.code(), Some(status), "{args:?}: {closed:?}");
        assert!(closed.stderr.is_empty(), "{args:?}: {closed:?}");
    }
}

#[test]
fn config_check_keeps_its_status_with_stderr_closed_before_the_first_byte() {
    let home = ScratchDir::new("closed-pipe-config-check");
    let settings = home.join("config/cortexkit/striatum.jsonc");
    fs::create_dir_all(settings.parent().unwrap()).unwrap();
    let args = &["--check-config"];

    fs::write(&settings, "{}").unwrap();
    let valid = cli(&home, args).output().unwrap();
    assert_eq!(valid.status.code(), Some(0), "{valid:?}");
    assert!(valid.stdout.is_empty(), "{valid:?}");
    assert!(
        valid.stderr.starts_with(b"config check passed: "),
        "{valid:?}"
    );
    let closed = cli(&home, args).stderr(without_reader()).output().unwrap();
    assert_eq!(closed.status, valid.status, "{closed:?}");

    // Validation emits a warning before rejecting the unknown option.
    fs::write(
        &settings,
        r#"{"accounts":{"model_families":{}},"unknown-option":true}"#,
    )
    .unwrap();
    let invalid = cli(&home, args).output().unwrap();
    assert_eq!(invalid.status.code(), Some(1), "{invalid:?}");
    let diagnostics = String::from_utf8_lossy(&invalid.stderr);
    assert!(
        diagnostics.starts_with("[striatum] ignored retired key"),
        "{diagnostics}"
    );
    assert!(diagnostics.contains("unknown-option"), "{diagnostics}");
    let closed = cli(&home, args).stderr(without_reader()).output().unwrap();
    assert_eq!(closed.status, invalid.status, "{closed:?}");
}

#[cfg(target_os = "linux")]
#[test]
fn stdout_errors_other_than_a_closed_pipe_still_fail() {
    let home = ScratchDir::new("full-output");
    for arg in ["--help", "--manifest"] {
        let full = fs::OpenOptions::new()
            .write(true)
            .open("/dev/full")
            .unwrap();
        let output = cli(&home, &[arg]).stdout(full).output().unwrap();
        assert_eq!(output.status.code(), Some(1), "{arg}: {output:?}");
        let error = String::from_utf8_lossy(&output.stderr);
        assert!(
            error.starts_with("The output could not be written: "),
            "{arg}: {error}"
        );
        assert_eq!(error.lines().count(), 1, "{arg}: {error}");
    }
}

#[test]
fn required_probes_fail_cleanly_with_stdout_closed_before_the_first_byte() {
    let home = ScratchDir::new("closed-pipe-required");
    for arg in [
        "--manifest",
        "--print-manifest",
        "--causes",
        "--print-config-schema",
        "--ck-domain",
    ] {
        let open = cli(&home, &[arg]).output().unwrap();
        assert_eq!(open.status.code(), Some(0), "{arg}: {open:?}");
        if arg == "--ck-domain" {
            assert_eq!(
                open.stdout,
                b"AI Model Routing: lift a block on a key or a model and preview model picks\n"
            );
        } else {
            let value: serde_json::Value = serde_json::from_slice(&open.stdout).unwrap();
            assert!(value.is_object(), "{arg}: {value:?}");
        }

        let closed = cli(&home, &[arg])
            .stdout(without_reader())
            .output()
            .unwrap();
        assert_eq!(closed.status.code(), Some(1), "{arg}: {closed:?}");
        let error = String::from_utf8_lossy(&closed.stderr);
        assert!(
            error.starts_with("The output could not be written: "),
            "{arg}: {error}"
        );
        assert_eq!(error.lines().count(), 1, "{arg}: {error}");
    }
}
