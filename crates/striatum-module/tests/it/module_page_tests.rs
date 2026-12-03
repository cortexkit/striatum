//! Keep the public module page in step with the settings schema routing
//! declares. The desktop app's "?" button on a setting opens the page at an
//! anchor derived from that setting's key, so every setting needs a heading
//! there and no heading may point at a setting that no longer exists.
//!
//! The anchor is the setting's JSON pointer with every segment the person
//! chooses removed: array indices and map keys. So
//! `/consumers/<consumer name>/runners/<index>/module` becomes
//! `/consumers/runners/module`, and the map `/consumers` itself is one
//! heading. `oneOf`/`anyOf`/`allOf` variants add no segment; their fields are
//! merged. A map or list whose entries are not objects is a single setting.

use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;

use serde_json::{Map, Value};

/// What a heading at one anchor documents.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
enum Kind {
    /// A setting the person edits directly. Needs a heading.
    Leaf,
    /// A map or list of records. Needs a heading of its own, because the app
    /// shows the collection as one setting before its fields.
    Collection,
    /// A fixed object grouping other settings. A heading is allowed but not
    /// required.
    Group,
}

struct Walker<'a> {
    defs: &'a Map<String, Value>,
    anchors: BTreeMap<String, BTreeSet<Kind>>,
}

impl Walker<'_> {
    /// Follow `$ref` chains into `$defs`, letting keys beside a reference
    /// override the referenced definition, as the schema generator writes them.
    fn resolve(&self, node: &Value) -> Map<String, Value> {
        let mut node = node.as_object().cloned().unwrap_or_default();
        for _ in 0..32 {
            let Some(reference) = node.remove("$ref") else {
                return node;
            };
            let name = reference
                .as_str()
                .and_then(|reference| reference.strip_prefix("#/$defs/"))
                .unwrap_or_else(|| panic!("unsupported schema reference {reference}"));
            let mut target = self.defs[name]
                .as_object()
                .unwrap_or_else(|| panic!("definition {name} is not an object"))
                .clone();
            target.extend(node);
            node = target;
        }
        panic!("schema references nest too deeply")
    }

    /// Fields of an object node, including every field of every variant.
    fn fields(&self, node: &Map<String, Value>) -> Map<String, Value> {
        let mut fields = node
            .get("properties")
            .and_then(Value::as_object)
            .cloned()
            .unwrap_or_default();
        for union in ["oneOf", "anyOf", "allOf"] {
            for variant in node
                .get(union)
                .and_then(Value::as_array)
                .into_iter()
                .flatten()
            {
                for (name, field) in self.fields(&self.resolve(variant)) {
                    fields.entry(name).or_insert(field);
                }
            }
        }
        fields
    }

    /// The schema of a map's entries, if the node is a map.
    fn map_entries(node: &Map<String, Value>) -> Vec<Value> {
        let mut entries: Vec<Value> = node
            .get("patternProperties")
            .and_then(Value::as_object)
            .map(|patterns| patterns.values().cloned().collect())
            .unwrap_or_default();
        if let Some(entry @ Value::Object(_)) = node.get("additionalProperties") {
            entries.push(entry.clone());
        }
        entries
    }

    fn record(&mut self, anchor: &str, kind: Kind) {
        self.anchors
            .entry(anchor.to_owned())
            .or_default()
            .insert(kind);
    }

    fn walk(&mut self, node: &Value, anchor: &str, depth: usize) {
        assert!(depth < 64, "settings schema nests too deeply at {anchor}");
        let node = self.resolve(node);
        let fields = self.fields(&node);
        let entries = Self::map_entries(&node);
        let items = node.get("items").filter(|items| items.is_object());

        if !fields.is_empty() && !anchor.is_empty() {
            self.record(anchor, Kind::Group);
        }
        for (name, field) in &fields {
            self.walk(field, &format!("{anchor}/{name}"), depth + 1);
        }
        for entry in entries.iter().chain(items) {
            let entry_fields = self.fields(&self.resolve(entry));
            if entry_fields.is_empty() {
                // A map of strings or a list of strings is one setting.
                self.record(anchor, Kind::Leaf);
                continue;
            }
            for name in entry_fields.keys() {
                assert!(
                    !fields.contains_key(name),
                    "anchor collision at {anchor}/{name}: a fixed field and a field of \
                     the entries under {anchor} would share one heading"
                );
            }
            self.record(anchor, Kind::Collection);
            self.walk(entry, anchor, depth + 1);
        }
        if fields.is_empty() && entries.is_empty() && items.is_none() {
            self.record(anchor, Kind::Leaf);
        }
    }
}

fn anchors(schema: &Value) -> BTreeMap<String, BTreeSet<Kind>> {
    let empty = Map::new();
    let mut walker = Walker {
        defs: schema
            .get("$defs")
            .and_then(Value::as_object)
            .unwrap_or(&empty),
        anchors: BTreeMap::new(),
    };
    walker.walk(schema, "", 0);
    walker.anchors
}

/// Code-span headings in the page's `## Settings` section, in page order.
/// Every heading below `##` in that section must be a setting key, so a
/// heading that is not a code span is returned verbatim and reported as
/// unmatched.
fn settings_headings(page: &str) -> Vec<String> {
    let mut headings = Vec::new();
    let mut in_settings = false;
    let mut in_fence = false;
    for line in page.lines() {
        if line.trim_start().starts_with("```") {
            in_fence = !in_fence;
            continue;
        }
        if in_fence || !line.starts_with('#') {
            continue;
        }
        let level = line.chars().take_while(|c| *c == '#').count();
        let text = line[level..].trim();
        if level <= 2 {
            in_settings = level == 2 && text == "Settings";
            continue;
        }
        if in_settings {
            let key = text
                .strip_prefix('`')
                .and_then(|text| text.strip_suffix('`'))
                .filter(|key| !key.contains('`'))
                .unwrap_or(text);
            headings.push(key.to_owned());
        }
    }
    headings
}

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
    let anchors = anchors(&declared_schema());
    let headings = settings_headings(&module_page());

    let mut seen = BTreeSet::new();
    let duplicated: Vec<_> = headings
        .iter()
        .filter(|heading| !seen.insert(heading.as_str()))
        .collect();
    let unknown: Vec<_> = headings
        .iter()
        .filter(|heading| !anchors.contains_key(heading.as_str()))
        .collect();
    let missing: Vec<_> = anchors
        .iter()
        .filter(|(anchor, kinds)| {
            !seen.contains(anchor.as_str()) && kinds.iter().any(|kind| *kind != Kind::Group)
        })
        .map(|(anchor, _)| anchor)
        .collect();
    assert!(
        missing.is_empty() && unknown.is_empty() && duplicated.is_empty(),
        "docs/module/striatum.md is out of step with the settings schema.\n\
         missing headings: {missing:?}\n\
         headings matching no setting or group: {unknown:?}\n\
         repeated headings: {duplicated:?}"
    );
}

#[test]
fn anchors_drop_chosen_segments_and_merge_variants() {
    let schema = serde_json::json!({
        "$defs": {
            "Entry": {"type": "object", "properties": {
                "runners": {"type": "array", "items": {"type": "object", "properties": {
                    "module": {"type": "string"}
                }}},
                "tags": {"type": "array", "items": {"type": "string"}}
            }}
        },
        "type": "object",
        "properties": {
            "consumers": {"type": "object", "patternProperties": {
                "^\\S+$": {"$ref": "#/$defs/Entry"}
            }},
            "weights": {"type": "object", "additionalProperties": {"type": "number"}},
            "choice": {"oneOf": [
                {"type": "object", "properties": {"a": {"type": "string"}}},
                {"type": "object", "properties": {"b": {"type": "integer"}}}
            ]},
            "group": {"type": "object", "properties": {"flag": {"type": "boolean"}}}
        }
    });
    let kinds = |list: &[Kind]| list.iter().copied().collect::<BTreeSet<_>>();
    let expected: BTreeMap<String, BTreeSet<Kind>> = [
        ("/choice", kinds(&[Kind::Group])),
        ("/choice/a", kinds(&[Kind::Leaf])),
        ("/choice/b", kinds(&[Kind::Leaf])),
        ("/consumers", kinds(&[Kind::Collection, Kind::Group])),
        (
            "/consumers/runners",
            kinds(&[Kind::Collection, Kind::Group]),
        ),
        ("/consumers/runners/module", kinds(&[Kind::Leaf])),
        ("/consumers/tags", kinds(&[Kind::Leaf])),
        ("/group", kinds(&[Kind::Group])),
        ("/group/flag", kinds(&[Kind::Leaf])),
        ("/weights", kinds(&[Kind::Leaf])),
    ]
    .into_iter()
    .map(|(anchor, kinds)| (anchor.to_owned(), kinds))
    .collect();
    assert_eq!(anchors(&schema), expected);
}

#[test]
#[should_panic(expected = "anchor collision at /mixed/name")]
fn a_fixed_field_sharing_a_name_with_a_map_entry_field_is_refused() {
    let schema = serde_json::json!({
        "type": "object",
        "properties": {"mixed": {
            "type": "object",
            "properties": {"name": {"type": "string"}},
            "additionalProperties": {"type": "object", "properties": {"name": {"type": "string"}}}
        }}
    });
    anchors(&schema);
}

#[test]
fn settings_headings_are_read_only_from_the_settings_section() {
    let page = "# Title\n\n## Features\n\n### `/elsewhere`\n\n## Settings\n\n\
                ### `/accounts`\n\n```sh\n# a shell comment\n```\n\n#### `/accounts/floors`\n\n\
                ### Plain words\n\n## Commands\n\n### `/after`\n";
    assert_eq!(
        settings_headings(page),
        ["/accounts", "/accounts/floors", "Plain words"]
    );
}
