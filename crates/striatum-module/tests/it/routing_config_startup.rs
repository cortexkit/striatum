//! Exercise startup and offline checks for the routing file. When the daemon
//! does not manage settings, bad operator policy must stop the module before it
//! can serve routes.

use std::path::{Path, PathBuf};
use std::process::{Command, Output};

use subc_client_rs::config::CONFIG_GATE_CAPABILITY;
use subc_protocol::{Flags, Frame, FrameType, Priority, SUBC_MODULE_ID_ENV};
use subc_transport::{read_frame, write_frame};
use tokio::time::timeout;

use super::managed_settings::{launch_with_ack, wait_until_serving, DEADLINE};
use super::routing_child_tests::{RoutingChild, StartupTrace};
use super::store_template_tests::copy_migrated_store;

struct Home(cortexkit_test_support::ScratchDir);

impl Home {
    fn new() -> Self {
        let home = Self(cortexkit_test_support::ScratchDir::new("routing-startup"));
        for xdg in [false, true] {
            std::fs::create_dir_all(home.config_dir(xdg)).unwrap();
        }
        home
    }

    fn config_dir(&self, xdg: bool) -> PathBuf {
        self.0
            .join(if xdg { "xdg" } else { ".config" })
            .join("cortexkit")
    }

    fn run(&self, xdg: bool) -> Output {
        self.run_with_args(
            xdg,
            &[
                "--subc",
                self.0.join("missing-connection-file").to_str().unwrap(),
            ],
        )
    }

    fn run_with_args(&self, xdg: bool, args: &[&str]) -> Output {
        self.command(xdg).args(args).output().unwrap()
    }

    async fn run_with_file_settings(&self) -> Output {
        let (child, _peer, _) = launch_with_ack(
            &self.0,
            self.command(true),
            vec![],
            &mut StartupTrace::new(),
        )
        .await;
        wait_for_output(child).await
    }

    async fn assert_file_settings_serve(&self, command: Command) {
        copy_migrated_store(&self.0);
        let mut startup = StartupTrace::new();
        let (child, mut peer, hello) =
            launch_with_ack(&self.0, command, vec![], &mut startup).await;
        let control_frame = |ty, corr| {
            Frame::build_with_version(
                hello.header.ver,
                ty,
                Flags::new(false, Priority::Passive, false),
                0,
                0,
                corr,
                vec![],
            )
            .unwrap()
        };
        let reply = timeout(DEADLINE, async {
            write_frame(&mut peer, &control_frame(FrameType::Ping, 800)).await?;
            read_frame(&mut peer).await
        })
        .await
        .unwrap_or_else(|_| panic!("routing did not answer PING\n{startup}{}", child.stderr()));
        let pong = match reply {
            Ok(Some(frame)) => frame,
            other => {
                let output = wait_for_output(child).await;
                panic!(
                    "expected PONG, got {other:?}: {}",
                    String::from_utf8_lossy(&output.stderr)
                );
            }
        };
        assert_eq!((pong.header.ty, pong.header.corr), (FrameType::Pong, 800));
        wait_until_serving(&mut peer, hello.header.ver).await;
        write_frame(&mut peer, &control_frame(FrameType::Goodbye, 0))
            .await
            .unwrap();
        let output = wait_for_output(child).await;
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
    }

    fn command(&self, xdg: bool) -> Command {
        let binary =
            cortexkit_test_support::stage_test_binary(Path::new(env!("CARGO_BIN_EXE_ck-striatum")));
        let mut command = cortexkit_test_support::fenced_command(&binary, &self.0);
        command
            .env("HOME", self.0.path())
            .env_remove("XDG_CONFIG_HOME")
            .env_remove("APPDATA")
            .env_remove("USERPROFILE")
            .env_remove(SUBC_MODULE_ID_ENV);
        if xdg {
            command.env("XDG_CONFIG_HOME", self.0.join("xdg"));
        }
        command
    }
}

async fn wait_for_output(mut child: RoutingChild) -> Output {
    timeout(DEADLINE, child.wait_with_output())
        .await
        .expect("routing did not exit")
        .unwrap()
}

fn stderr(output: Output) -> String {
    assert!(!output.status.success());
    String::from_utf8(output.stderr).unwrap()
}

/// The path fragment an option error prints: `main` renders errors with
/// `Display`, so the message holds the plain path, backslashes unescaped.
fn displayed_path_fragment(path: &Path) -> String {
    path.display().to_string()
}

async fn invalid_startup(document: &str, token: &str) {
    let home = Home::new();
    std::fs::write(home.config_dir(true).join("striatum.jsonc"), document).unwrap();
    let message = stderr(home.run_with_file_settings().await);
    assert!(message.contains(token), "{message}");
    assert!(message.contains("striatum.jsonc"), "{message}");
    assert!(!message.contains("missing-connection-file"), "{message}");
}

// The in-process `refusal_case!` contract tests and old-shape tests in
// `config_overrides` check every refusal message, including the converter
// remedy, on first load and on reload. This spawn verifies that file mode
// refuses to serve after an invalid startup document.
#[tokio::test]
async fn old_explicit_only_providers_refuses_startup_with_converter() {
    invalid_startup(
        r#"{"model_routing":{"explicit_only_providers":["anthropic-platform"]}}"#,
        "ck-striatum config-convert",
    )
    .await;
}

#[tokio::test]
async fn absent_routing_file_with_xdg_does_not_read_home_file() {
    let home = Home::new();
    std::fs::write(home.config_dir(false).join("striatum.jsonc"), "not json").unwrap();
    home.assert_file_settings_serve(home.command(true)).await;
}

#[tokio::test]
async fn striatum_startup_and_check_config_name_the_settings_file() {
    for xdg in [false, true] {
        for primary_exists in [false, true] {
            let home = Home::new();
            let directory = home.config_dir(xdg);
            let primary = directory.join("striatum.jsonc");
            if primary_exists {
                std::fs::write(&primary, "{}").unwrap();
            }
            home.assert_file_settings_serve(home.command(xdg)).await;
            let output = home.run_with_args(xdg, &["--check-config"]);
            let report = String::from_utf8(output.stderr).unwrap();
            assert!(output.status.success(), "{report}");
            assert!(
                report.contains(&format!("config check passed: {}", primary.display())),
                "{report}"
            );
        }
    }
}

#[tokio::test]
async fn check_config_refuses_a_consumer_name_the_declared_schema_rejects() {
    let home = Home::new();
    let path = home.config_dir(true).join("striatum.jsonc");
    std::fs::write(
        &path,
        r#"{"consumer_priorities":{"broca classifier":"interactive"}}"#,
    )
    .unwrap();
    home.assert_file_settings_serve(home.command(true)).await;

    let message = stderr(home.run_with_args(true, &["--check-config"]));
    assert!(
        message.contains(&displayed_path_fragment(&path)),
        "{message}"
    );
    assert!(
        message.contains("/consumer_priorities/broca classifier"),
        "{message}"
    );
}

#[tokio::test]
async fn non_default_module_id_reads_and_declares_its_own_settings_file() {
    let home = Home::new();
    let path = home.config_dir(true).join("striatum-secondary.jsonc");
    std::fs::write(&path, "{}").unwrap();
    std::fs::write(home.config_dir(true).join("striatum.jsonc"), "not json").unwrap();
    let command = || {
        let mut command = home.command(true);
        command.env(SUBC_MODULE_ID_ENV, "striatum-secondary");
        command
    };

    home.assert_file_settings_serve(command()).await;
    let output = command().arg("--check-config").output().unwrap();
    let report = String::from_utf8(output.stderr).unwrap();
    assert!(output.status.success(), "{report}");
    assert!(
        report.contains(&format!("config check passed: {}", path.display())),
        "{report}"
    );

    let (child, mut peer, hello) = launch_with_ack(
        &home.0,
        command(),
        vec![CONFIG_GATE_CAPABILITY.into()],
        &mut StartupTrace::new(),
    )
    .await;
    let declare = timeout(DEADLINE, read_frame(&mut peer))
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert_eq!(declare.header.ty, FrameType::Request);
    let declaration: serde_json::Value = serde_json::from_slice(&declare.body).unwrap();
    assert_eq!(declaration["op"], "config.declare");
    assert_eq!(declaration["user_file"], path.to_str().unwrap());
    let goodbye = Frame::build_with_version(
        hello.header.ver,
        FrameType::Goodbye,
        Flags::new(false, Priority::Passive, false),
        0,
        0,
        0,
        vec![],
    )
    .unwrap();
    write_frame(&mut peer, &goodbye).await.unwrap();
    let output = wait_for_output(child).await;
    assert!(output.status.success(), "{output:?}");
}

#[cfg(windows)]
#[test]
fn check_config_refuses_windows_device_names_and_invalid_filename_characters() {
    let home = Home::new();
    for id in ["cOn", "NUL.backup", "COM1", "LPT²", "foo:bar", "foo?bar"] {
        let output = home
            .command(true)
            .env(SUBC_MODULE_ID_ENV, id)
            .arg("--check-config")
            .output()
            .unwrap();
        let message = stderr(output);
        assert!(
            message.contains("cannot form a settings filename"),
            "{id}: {message}"
        );
    }
}

#[test]
fn check_config_accepts_slashed_catalog_model_keys() {
    let home = Home::new();
    std::fs::write(
        home.config_dir(true).join("striatum.jsonc"),
        r#"{"models":{
            "cloudflare-workers-ai/@cf/cloudflare/clef":{
                "pin_only":false,"only_for":["broca.classifier"]
            },
            "cloudflare-workers-ai/@cf/cloudflare/clef-flash":{
                "pin_only":false,"only_for":["broca.classifier"]
            },
            "openai/gpt-6.2-sol/xhigh":{"pin_only":true}
        }}"#,
    )
    .unwrap();
    let output = home.run_with_args(true, &["--check-config"]);
    let report = String::from_utf8(output.stderr).unwrap();
    assert!(output.status.success(), "{report}");
    assert!(report.contains("config check passed:"), "{report}");
}

#[test]
fn empty_xdg_config_home_falls_back_to_home() {
    let home = Home::new();
    let expected = home.config_dir(false).join("striatum.jsonc");
    let output = home
        .command(false)
        .env("XDG_CONFIG_HOME", "")
        .arg("--check-config")
        .output()
        .unwrap();
    let report = String::from_utf8(output.stderr).unwrap();
    assert!(output.status.success(), "{report}");
    assert!(
        report.contains(&format!("config check passed: {}", expected.display())),
        "{report}"
    );
}

#[tokio::test]
async fn removed_model_naming_refuses_startup_and_check_config() {
    for document in [
        r#"{"model_naming":{}}"#,
        r#"{"model_naming":null}"#,
        r#"{"model_routing":{"model_naming":{}}}"#,
        r#"{"model_routing":{"model_naming":null}}"#,
    ] {
        let home = Home::new();
        let primary = home.config_dir(true).join("striatum.jsonc");
        std::fs::write(&primary, document).unwrap();
        for output in [
            home.run_with_file_settings().await,
            home.run_with_args(true, &["--check-config"]),
        ] {
            let message = stderr(output);
            assert!(
                message.contains("config_key_removed: model_naming"),
                "{message}"
            );
            assert!(message.contains("removed"), "{message}");
            assert!(message.contains("striatum.jsonc"), "{message}");
            assert!(!message.contains("missing-connection-file"), "{message}");
        }
    }
}

#[tokio::test]
async fn striatum_invalid_settings_file_refuses_startup_and_check_config() {
    let home = Home::new();
    let primary = home.config_dir(true).join("striatum.jsonc");
    std::fs::write(&primary, "not json").unwrap();
    for output in [
        home.run_with_file_settings().await,
        home.run_with_args(true, &["--check-config"]),
    ] {
        let message = stderr(output);
        assert!(
            message.contains(&format!(
                "invalid config in {}",
                displayed_path_fragment(&primary)
            )),
            "{message}"
        );
        assert!(!message.contains("missing-connection-file"), "{message}");
    }
}

#[test]
fn missing_config_home_refuses_relative_fallback_at_startup() {
    let home = Home::new();
    let missing_connection = home.0.join("missing-connection-file");
    let mut command = home.command(false);
    let message = stderr(
        command
            .current_dir(home.0.path())
            .env_remove("XDG_CONFIG_HOME")
            .env_remove("APPDATA")
            .env_remove("USERPROFILE")
            .env_remove("HOME")
            .args([
                std::ffi::OsStr::new("--subc"),
                missing_connection.as_os_str(),
            ])
            .output()
            .unwrap(),
    );
    assert!(
        message.contains("routing config home is relative"),
        "{message}"
    );
    assert!(message.contains(".config"), "{message}");
    assert!(message.contains("XDG_CONFIG_HOME"), "{message}");
    assert!(message.contains("HOME"), "{message}");
}

#[test]
fn relative_xdg_config_home_is_refused_instead_of_falling_back_to_absolute_home() {
    let home = Home::new();
    let message = stderr(
        home.command(false)
            .current_dir(home.0.path())
            .env("XDG_CONFIG_HOME", "relative-config")
            .arg("--check-config")
            .output()
            .unwrap(),
    );
    assert!(
        message.contains("routing config home is relative"),
        "{message}"
    );
    assert!(message.contains("relative-config"), "{message}");
    assert!(message.contains("XDG_CONFIG_HOME"), "{message}");
}

#[test]
fn connection_failure_takes_precedence_over_invalid_settings_file() {
    let home = Home::new();
    std::fs::write(home.config_dir(true).join("striatum.jsonc"), "not json").unwrap();
    let message = stderr(home.run(true));
    assert!(message.contains("reading connection file"), "{message}");
    assert!(message.contains("missing-connection-file"), "{message}");
    assert!(!message.contains("invalid config"), "{message}");
}

#[test]
fn one_shot_output_modes_add_no_stderr_logging() {
    let home = Home::new();
    for mode in ["--print-manifest", "--print-config-schema"] {
        let output = home.run_with_args(true, &[mode]);
        assert!(output.status.success(), "{output:?}");
        assert!(output.stderr.is_empty(), "{output:?}");
        assert!(
            !output.stdout.is_empty(),
            "{mode} must still print its output"
        );
    }
}

#[test]
fn check_config_binary_prints_five_anonymous_count_lines_offline() {
    let home = Home::new();
    let primary = home.config_dir(true).join("striatum.jsonc");
    std::fs::write(
        &primary,
        r#"{
        "providers":{"private-provider":{"subscription":true,"pin_only":false}},
        "runners":[{"module":"private-runner","routes":["private-provider"]}]
    }"#,
    )
    .unwrap();
    let binary =
        cortexkit_test_support::stage_test_binary(Path::new(env!("CARGO_BIN_EXE_ck-striatum")));
    let run = |data: Option<&Path>| {
        let mut command = cortexkit_test_support::fenced_command(&binary, &home.0);
        command
            .env("XDG_CONFIG_HOME", home.0.join("xdg"))
            .env_remove("HOME")
            .env_remove("XDG_DATA_HOME")
            .arg("--check-config");
        if let Some(path) = data {
            command.env("XDG_DATA_HOME", path);
        }
        let output = command.output().unwrap();
        let text = String::from_utf8(output.stderr).unwrap();
        assert!(output.status.success(), "{text}");
        text.lines()
            .filter(|line| line.contains('='))
            .map(str::to_owned)
            .collect::<Vec<_>>()
    };
    let data = home.0.join("data");
    for counts in [run(None), run(Some(&data))] {
        assert_eq!(counts.len(), 5, "{counts:?}");
        assert_eq!(
            &counts[..3],
            [
                "subscription_rules=1",
                "exclusion_rules=1",
                "runner_route_rules=1"
            ]
        );
        assert!(counts[3].starts_with("catalog_facts=unavailable ("));
        assert!(counts[4].starts_with("vault_roster_credentials=unavailable ("));
        assert!(!counts.join("\n").contains("private"));
    }
}

#[cfg(windows)]
#[test]
fn check_config_binary_reads_the_store_in_windows_data_home_without_home() {
    let home = Home::new();
    let local_appdata = home.0.join("Test Local AppData");
    let roaming_appdata = home.0.join("Test Roaming AppData");
    let profile = home.0.join("Test User Profile");
    let override_home = home.0.join("Test XDG Data");
    let seed = |data: &Path, count| {
        let directory = data.join("cortexkit").join("striatum");
        std::fs::create_dir_all(&directory).unwrap();
        let conn = rusqlite::Connection::open(directory.join("store.db")).unwrap();
        conn.execute_batch("CREATE TABLE model_facts(id INTEGER PRIMARY KEY)")
            .unwrap();
        for id in 0..count {
            conn.execute("INSERT INTO model_facts VALUES (?1)", [id])
                .unwrap();
        }
    };
    seed(&local_appdata, 1);
    seed(&profile.join("AppData").join("Local"), 2);
    seed(&override_home, 3);
    // Module data lives in local app data, like the daemon's; a store under
    // the roaming APPDATA folder is never the default.
    seed(&roaming_appdata, 4);
    seed(&profile.join("AppData").join("Roaming"), 5);

    let run = |local_appdata: Option<&Path>, xdg: Option<&Path>, count| {
        let mut command = home.command(true);
        command
            .env_remove("HOME")
            .env_remove("XDG_DATA_HOME")
            .env_remove("LOCALAPPDATA")
            .env("APPDATA", &roaming_appdata)
            .env("USERPROFILE", &profile)
            .arg("--check-config");
        if let Some(local_appdata) = local_appdata {
            command.env("LOCALAPPDATA", local_appdata);
        }
        if let Some(xdg) = xdg {
            command.env("XDG_DATA_HOME", xdg);
        }
        let output = command.output().unwrap();
        let text = String::from_utf8(output.stderr).unwrap();
        assert!(output.status.success(), "{text}");
        assert!(
            text.lines()
                .any(|line| line == format!("catalog_facts={count}")),
            "{text}"
        );
    };
    run(Some(&local_appdata), None, 1);
    run(None, None, 2);
    run(Some(&local_appdata), Some(&override_home), 3);
}
