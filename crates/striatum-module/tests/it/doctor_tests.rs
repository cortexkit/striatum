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
            "fix.no_terminal",
            "fix.stale_digest"
        ]
    );
}

#[test]
fn doctor_log_manifest_is_current() {
    let metadata = ManifestMetadata::new(
        ModuleId::new("striatum").unwrap(),
        "https://github.com/cortexkit/striatum",
        vec![LogSource::new("logs/*.log").unwrap()],
    );
    let crate_dir = Path::new(env!("CARGO_MANIFEST_DIR"));
    let (generated, _) = cortexkit_log_manifest::generate(crate_dir, &metadata).unwrap();
    let checked_in = fs::read(crate_dir.join("doctor-manifest.json")).unwrap();
    assert!(
        generated.to_canonical_bytes().unwrap() == checked_in,
        "regenerate with cortexkit-log-manifest --crate crates/striatum-module"
    );
}
