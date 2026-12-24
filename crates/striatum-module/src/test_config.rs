//! Shared settings and the settings writer for routing tests.

use std::path::Path;

/// Settings that name Broca as the runner and every consumer of a full
/// installation, with nothing restricted or limited.
#[cfg(test)]
pub fn standard() -> serde_json::Value {
    serde_json::from_str(include_str!("../fixtures/standard-settings.json")).unwrap()
}

/// Selection tests that don't configure a runner expect Broca. State that reach
/// here; an explicitly empty list still tests a registry without runners.
pub fn document(document: &str) -> String {
    let Ok(json) = subc_jsonc::jsonc_to_json(document) else {
        return document.to_owned();
    };
    match serde_json::from_str::<serde_json::Value>(&json) {
        Ok(serde_json::Value::Object(settings)) if !settings.contains_key("runners") => {
            // Keep the written key order, which a round trip through Value loses.
            let end = json.rfind('}').unwrap();
            let separator = if settings.is_empty() { "" } else { "," };
            format!(
                "{}{}\"runners\":[{{\"module\":\"broca\",\"via_vault\":true}}]{}",
                &json[..end],
                separator,
                &json[end..]
            )
        }
        _ => document.to_owned(),
    }
}

pub fn write(path: impl AsRef<Path>, contents: impl AsRef<[u8]>) -> std::io::Result<()> {
    let bytes = contents.as_ref();
    let text = std::str::from_utf8(bytes)
        .map(document)
        .unwrap_or_else(|_| String::from_utf8_lossy(bytes).into_owned());
    std::fs::write(path, text)
}

pub fn write_raw(path: impl AsRef<Path>, contents: impl AsRef<[u8]>) -> std::io::Result<()> {
    std::fs::write(path, contents)
}
