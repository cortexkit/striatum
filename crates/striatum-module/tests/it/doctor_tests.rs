use std::fs;
use std::io;
use std::path::{Path, PathBuf};

use cortexkit_doctor::{CheckOutput, LogSource, ModuleId};
use cortexkit_doctor_conformance::{Adapter, Outcome};
use cortexkit_log_manifest::ManifestMetadata;
use cortexkit_test_support::{fenced_command, stage_test_binary, ScratchDir};
use striatum_store::{dev_descriptor, SqliteRouteStateStore};

use crate::store_template_tests::copy_migrated_store;

struct Routing(PathBuf);

impl Adapter for Routing {
    fn program(&self) -> &Path {
        &self.0
    }

    fn seed(&mut self, data: &Path, config: &Path) -> io::Result<()> {
        let store = data.join("cortexkit/striatum");
        fs::create_dir_all(&store)?;
        copy_migrated_store(&store);
        fs::create_dir_all(config.join("cortexkit"))?;
        fs::write(
            config.join("cortexkit/striatum.jsonc"),
            r#"{"catalog":{"poll_ms":0}}"#,
        )
    }
}

pub(super) struct DoctorChecks {
    home: ScratchDir,
    program: PathBuf,
}

const SETTINGS_FINDING: &str = concat!(
    r#"{"id":"settings.invalid","severity":"error","summary":"AI Model Routing can't use a value in its settings file. Run `ck config status` to see which one.","#,
    r#""evidence":[{"name":"path","kind":"path","value":{"category":"config","path":"/config/cortexkit/striatum.jsonc"}},"#,
    r#"{"name":"code","kind":"code","value":"invalid_routing_config"}],"fix":{"class":"none","needs_stop":false}}"#,
);

const MISSING_HISTORY_FINDING: &str = concat!(
    r#"{"id":"history.unusable","severity":"info","summary":"AI Model Routing can't use its history file. It starts an empty one by itself the next time it starts. Nothing has to be done.","#,
    r#""evidence":[{"name":"path","kind":"path","value":{"category":"data","path":"/data/cortexkit/striatum/history.db"}},"#,
    r#"{"name":"code","kind":"code","value":"missing"}],"fix":{"class":"none","needs_stop":false}}"#,
);

const IN_USE_FINDING: &str = concat!(
    r#"{"id":"store.in_use","severity":"info","summary":"AI Model Routing's store is in use, so it wasn't checked.","#,
    r#""evidence":[{"name":"store_path","kind":"path","value":{"category":"data","path":"/data/cortexkit/striatum/store.db"}},"#,
    r#"{"name":"history_path","kind":"path","value":{"category":"data","path":"/data/cortexkit/striatum/history.db"}}],"#,
    r#""fix":{"class":"none","needs_stop":false}}"#,
);

const IN_USE_EXTRAS: &str = concat!(
    r#","detail":"That is normal while AI Model Routing runs. If you think that the file is damaged, stop routing with the first command, check again with the second, and start it with the third. No Fonso can begin new work while routing is stopped.""#,
    r#","commands":["ck module stop striatum","ck doctor --full","ck module start striatum"]"#,
);

fn pinned_doctor_findings(running: bool, extras: bool) -> (String, String) {
    let mut store = if running {
        String::from(IN_USE_FINDING)
    } else {
        String::from(MISSING_HISTORY_FINDING)
    };
    if running && extras {
        assert_eq!(store.pop(), Some('}'));
        store.push_str(IN_USE_EXTRAS);
        store.push('}');
    }
    (SETTINGS_FINDING.to_owned(), store)
}

fn doctor_document(settings: &str, store: &str) -> String {
    format!("{{\"schema\":\"ck.doctor-check/v1\",\"findings\":[{settings},{store}]}}\n")
}

impl DoctorChecks {
    pub(super) fn new() -> Self {
        let home = ScratchDir::new("striatum-it-doctor-reads");
        let program = stage_test_binary(Path::new(env!("CARGO_BIN_EXE_ck-striatum")));
        Routing(program.clone())
            .seed(&home.join("data"), &home.join("config"))
            .unwrap();
        fs::write(
            home.join("config/cortexkit/striatum.jsonc"),
            r#"{"catalog":{"poll_ms":"invalid"}}"#,
        )
        .unwrap();
        fs::remove_file(home.join("data/cortexkit/striatum/history.db")).unwrap();
        Self { home, program }
    }

    pub(super) fn running_store(&self) -> SqliteRouteStateStore {
        let path = self.home.join("data/cortexkit/striatum/store.db");
        SqliteRouteStateStore::open(&dev_descriptor("striatum", path.to_str().unwrap())).unwrap()
    }

    pub(super) fn check(&self, full: bool, reads: Option<&str>) -> Vec<u8> {
        let mut command = fenced_command(&self.program, &self.home);
        command
            .args(["doctor", "check"])
            .env("XDG_DATA_HOME", self.home.join("data"))
            .env("XDG_CONFIG_HOME", self.home.join("config"))
            .env_remove("CORTEXKIT_DOCTOR_READS");
        if full {
            command.arg("--full");
        }
        command.arg("--json");
        if let Some(reads) = reads {
            command.env("CORTEXKIT_DOCTOR_READS", reads);
        }
        let output = command.output().unwrap();
        assert!(output.status.success(), "{output:?}");
        output.stdout
    }

    pub(super) fn cause_list_bytes(&self) -> Vec<u8> {
        let output = fenced_command(&self.program, &self.home)
            .arg("--causes")
            .output()
            .unwrap();
        assert!(output.status.success(), "{output:?}");
        assert!(output.stderr.is_empty(), "{output:?}");
        output.stdout
    }

    fn expand_fixture_paths(&self, mut document: String) -> String {
        let paths = [
            (
                self.home.join("config").join("cortexkit/striatum.jsonc"),
                "/config/cortexkit/striatum.jsonc",
            ),
            (
                self.home
                    .join("data")
                    .join("cortexkit/striatum")
                    .join("store.db"),
                "/data/cortexkit/striatum/store.db",
            ),
            (
                self.home
                    .join("data")
                    .join("cortexkit/striatum")
                    .join("history.db"),
                "/data/cortexkit/striatum/history.db",
            ),
        ];
        for (path, stable) in paths {
            document = document.replace(
                &serde_json::to_string(stable).unwrap(),
                &serde_json::to_string(&path).unwrap(),
            );
        }
        document
    }
}

#[test]
fn base_doctor_reader_form_keeps_its_bytes() {
    assert_legacy_doctor_form(None);
}

#[test]
fn published_extras_doctor_reader_form_keeps_its_bytes() {
    assert_legacy_doctor_form(Some("finding-extras/v1"));
}

fn assert_legacy_doctor_form(reads: Option<&str>) {
    let checks = DoctorChecks::new();
    for running in [false, true] {
        let _store = running.then(|| checks.running_store());
        let (settings, store) = pinned_doctor_findings(running, reads.is_some());
        let expected = checks.expand_fixture_paths(doctor_document(&settings, &store));
        for full in [false, true] {
            let bytes = checks.check(full, reads);
            CheckOutput::decode(&bytes).unwrap();
            assert_eq!(
                String::from_utf8(bytes).unwrap(),
                expected,
                "running={running}, full={full}"
            );
        }
    }
}

#[test]
fn causes_doctor_reader_form_adds_only_the_requested_members() {
    let checks = DoctorChecks::new();
    for running in [false, true] {
        let _store = running.then(|| checks.running_store());
        for (reads, extras) in [("causes/v1", false), ("finding-extras/v1,causes/v1", true)] {
            let (mut settings, mut store) = pinned_doctor_findings(running, extras);
            let store_cause = if running {
                r#"{"code":"not_checked_in_use","group":"wait","module":"cortexkit-doctor"}"#
            } else {
                r#"{"code":"history_repair_pending","group":"disk"}"#
            };
            assert_eq!(settings.pop(), Some('}'));
            assert_eq!(store.pop(), Some('}'));
            settings
                .push_str(r#","causes":[{"code":"settings_check_failed","group":"settings"}]}"#);
            store.push_str(&format!(r#","causes":[{store_cause}]}}"#));
            let expected = checks.expand_fixture_paths(doctor_document(&settings, &store));
            for full in [false, true] {
                let bytes = checks.check(full, Some(reads));
                let output = CheckOutput::decode(&bytes).unwrap();
                let codes: Vec<_> = output
                    .findings()
                    .iter()
                    .flat_map(|finding| finding.causes().iter().map(|cause| cause.code.as_str()))
                    .collect();
                assert_eq!(
                    codes,
                    [
                        "settings_check_failed",
                        if running {
                            "not_checked_in_use"
                        } else {
                            "history_repair_pending"
                        }
                    ]
                );
                assert_eq!(
                    String::from_utf8(bytes).unwrap(),
                    expected,
                    "running={running}, full={full}, reads={reads}"
                );
            }
        }
    }
}

#[test]
fn production_doctor_passes_read_only_conformance() {
    let program =
        cortexkit_test_support::stage_test_binary(Path::new(env!("CARGO_BIN_EXE_ck-striatum")));
    let mut passed = Vec::new();
    let mut skipped = Vec::new();
    for rule in cortexkit_doctor_conformance::run(&mut Routing(program)) {
        println!("{}: {:?}", rule.name, rule.outcome);
        match rule.outcome {
            Outcome::Passed => passed.push(rule.name),
            Outcome::Skipped { .. } => skipped.push(rule.name),
            outcome => panic!("{}: {outcome:?}", rule.name),
        }
    }
    passed.sort_unstable();
    skipped.sort_unstable();
    assert_eq!(
        passed,
        [
            "check.full",
            "check.read_only",
            "check.unasked_members",
            "cli.help",
            "manifest.digest",
            "manifest.valid",
            "output.valid"
        ]
    );
    // Routing has no fixes, so the conformance kit must not run a fix.
    assert_eq!(
        skipped,
        [
            "fix.full_recheck",
            "fix.module_running",
            "fix.no_change_on_refusal",
            "fix.no_presence_prompt",
            "fix.stale_digest"
        ]
    );
}

// Routing logs to stderr, which the CortexKit daemon captures as
// run/logs/striatum.stderr.log. `ck doctor` reads only the log sources the
// manifest advertises, so the manifest has to name that capture file.
#[test]
fn doctor_manifest_advertises_the_daemon_stderr_capture() {
    let program =
        cortexkit_test_support::stage_test_binary(Path::new(env!("CARGO_BIN_EXE_ck-striatum")));
    let output = std::process::Command::new(program)
        .args(["doctor", "manifest"])
        .output()
        .unwrap();
    assert!(output.status.success(), "{output:?}");
    let manifest: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(
        manifest["logs"],
        serde_json::json!([{
            "dir": "run",
            "format": "subc-stderr/v1",
            "glob": "striatum.stderr.log"
        }])
    );
}

#[test]
fn doctor_log_manifest_is_current() {
    let metadata = ManifestMetadata::new(
        ModuleId::new("striatum").unwrap(),
        "https://github.com/cortexkit/striatum",
        vec![LogSource::run(&ModuleId::new("striatum").unwrap())],
    );
    let crate_dir = Path::new(env!("CARGO_MANIFEST_DIR"));
    // The store crate logs from inside the ck-striatum process too, so its
    // messages land in the same stderr capture and need templates as well.
    let crate_dirs = [crate_dir.to_path_buf(), crate_dir.join("../striatum-store")];
    let (generated, _) = cortexkit_log_manifest::generate_many(&crate_dirs, &metadata).unwrap();
    let checked_in = fs::read(crate_dir.join("doctor-manifest.json")).unwrap();
    assert!(
        generated.to_canonical_bytes().unwrap() == checked_in,
        "regenerate with cortexkit-log-manifest --crate crates/striatum-module \
         --crate crates/striatum-store --out crates/striatum-module/doctor-manifest.json"
    );
}
