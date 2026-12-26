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

/// A retired setting stays declared, so that a settings file that names it
/// stays valid, but the page no longer describes it.
fn drop_retired_settings(schema: &mut Value) {
    match schema {
        Value::Object(node) => {
            if let Some(Value::Object(fields)) = node.get_mut("properties") {
                fields.retain(|_, field| field["deprecated"] != true);
            }
            node.values_mut().for_each(drop_retired_settings);
        }
        Value::Array(nodes) => nodes.iter_mut().for_each(drop_retired_settings),
        _ => {}
    }
}

#[test]
fn module_page_has_one_heading_for_every_declared_setting() {
    // The coverage check walks schema fields, so resolve local references first.
    let schema = Schema::new(declared_schema()).expect("invalid declared settings schema");
    let mut documented = schema.normalized().clone();
    drop_retired_settings(&mut documented);
    let coverage = settings_coverage(&documented, &module_page())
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
