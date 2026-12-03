//! The desktop app's settings help opens the module page at an anchor derived
//! from the setting key. Check that those anchors match the declared settings.

use std::path::Path;

use serde_json::Value;
use subc_config::{settings_coverage, Schema};

fn declared_schema() -> Value {
    let home = cortexkit_test_support::ScratchDir::new("module-page");
    let binary =
        cortexkit_test_support::stage_test_binary(Path::new(env!("CARGO_BIN_EXE_ck-striatum")));
    let output = cortexkit_test_support::fenced_command(&binary, &home)
        .env("HOME", home.path())
        .arg("--print-config-schema")
        .output()
        .unwrap();
    assert!(output.status.success(), "{output:?}");
    serde_json::from_slice(&output.stdout).unwrap()
}

fn module_page() -> String {
    let path = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../docs/module/striatum.md");
    std::fs::read_to_string(&path).unwrap_or_else(|error| panic!("{}: {error}", path.display()))
}

#[test]
fn module_page_has_one_heading_for_every_declared_setting() {
    // The coverage check walks schema fields, so resolve local references first.
    let schema = Schema::new(declared_schema()).expect("invalid declared settings schema");
    let coverage = settings_coverage(schema.normalized(), &module_page())
        .expect("normalized settings schema must have an object root");
    assert!(
        coverage.section_found
            && coverage.missing.is_empty()
            && coverage.unknown.is_empty()
            && coverage.duplicate.is_empty(),
        "docs/module/striatum.md is out of step with the settings schema.\n\
         Settings section found: {}\n\
         missing headings: {:?}\n\
         headings matching no setting or group: {:?}\n\
         duplicate keys: {:?}",
        coverage.section_found,
        coverage.missing,
        coverage.unknown,
        coverage.duplicate,
    );
}
