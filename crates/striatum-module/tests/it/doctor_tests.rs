use std::fs;
use std::io;
use std::path::{Path, PathBuf};

use cortexkit_doctor::{LogSource, ModuleId};
use cortexkit_doctor_conformance::{Adapter, Outcome};
use cortexkit_log_manifest::ManifestMetadata;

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
