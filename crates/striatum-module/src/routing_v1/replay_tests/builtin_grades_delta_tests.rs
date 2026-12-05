use std::collections::BTreeMap;

use serde::Deserialize;
use serde_json::Value;

pub(super) const CATALOG_FINGERPRINT: &str = "78c75a9b01984d50";

pub(super) fn before<'a>(file: &str, fingerprint: &'a str) -> &'a str {
    match file {
        "availability" | "report-outcomes" => {
            assert_eq!(fingerprint, CATALOG_FINGERPRINT);
            "fdf01bf739c43b32"
        }
        _ => fingerprint,
    }
}

#[derive(Deserialize)]
struct Change {
    paths: BTreeMap<String, Vec<String>>,
    edit: Edit,
}

#[derive(Deserialize)]
#[serde(tag = "op", rename_all = "snake_case")]
enum Edit {
    Replace {
        before: Value,
        after: Value,
    },
    List {
        remove: Vec<Value>,
        #[serde(default)]
        append: Vec<Value>,
    },
}

/// A fresh store no longer has the bundled models. Project only the listed
/// fingerprint, route-state, block order and diagnostic changes onto the
/// historical frames so all other values are still compared as recorded.
pub(super) fn apply(file: &str, expected: &mut Value) {
    if !matches!(
        file,
        "availability" | "availability-public" | "report-outcomes"
    ) {
        return;
    }
    let changes: Vec<Change> = serde_json::from_str(include_str!(
        "../../../fixtures/replay/builtin-grades-delta.json"
    ))
    .unwrap();
    for Change { paths, edit } in changes {
        for path in paths.get(file).into_iter().flatten() {
            let value = expected
                .pointer_mut(path)
                .unwrap_or_else(|| panic!("missing archived path: {file}{path}"));
            match &edit {
                Edit::Replace { before, after } => {
                    assert_eq!(value, before, "archived value at {file}{path}");
                    *value = after.clone();
                }
                Edit::List { remove, append } => {
                    let rows = value.as_array_mut().expect("archived list");
                    let matched: Vec<_> = rows.iter().filter(|row| remove.contains(row)).collect();
                    assert_eq!(
                        matched,
                        remove.iter().collect::<Vec<_>>(),
                        "archived entries at {file}{path}"
                    );
                    rows.retain(|row| !remove.contains(row));
                    rows.extend(append.iter().cloned());
                }
            }
        }
    }
}
