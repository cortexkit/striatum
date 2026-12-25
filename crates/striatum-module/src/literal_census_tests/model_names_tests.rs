//! No code changes the letters of a model's name.
//!
//! A model id is compared exactly as the catalog spells it, and some providers
//! write theirs with capitals. A name in small letters finds neither such a model
//! nor its blocks, and the model can then never run.

use super::*;

/// Code that may fold a model's name, with the reason.
const FOLDS: &[(&str, &str)] = &[
    // The index that finds the catalog's spelling for a name written otherwise.
    (
        "striatum-module/src/account_selection/fact_index.rs",
        "fact.model_id",
    ),
    // Finds a quota window's title within the name, not the model itself.
    ("striatum-core/src/accounts/types.rs", "model"),
];

const FOLDING_METHODS: &[&str] = &[
    "to_ascii_lowercase",
    "to_lowercase",
    "make_ascii_lowercase",
    "to_ascii_uppercase",
    "to_uppercase",
    "make_ascii_uppercase",
];

/// Whether an expression reads something named after a model, such as `model`,
/// `params.model` or `fact.model_id`.
fn names_a_model(expression: &str) -> bool {
    expression
        .split(|c: char| !(c.is_ascii_alphanumeric() || c == '_'))
        .any(|word| word.split('_').any(|part| part == "model"))
}

/// The index of the `)` that closes the call opened at `open`.
fn call_end(code: &[u8], open: usize) -> usize {
    let mut depth = 0;
    (open..code.len())
        .find(|&at| {
            match code[at] {
                b'(' => depth += 1,
                b')' => depth -= 1,
                _ => {}
            }
            depth == 0
        })
        .unwrap_or(code.len())
}

/// Where the expression starts whose method is called at `dot`.
fn receiver_start(code: &[u8], dot: usize) -> usize {
    let mut at = dot;
    loop {
        while at > 0 && code[at - 1].is_ascii_whitespace() {
            at -= 1;
        }
        if at > 0 && code[at - 1] == b')' {
            let mut depth = 0;
            while at > 0 {
                at -= 1;
                match code[at] {
                    b')' => depth += 1,
                    b'(' => depth -= 1,
                    _ => {}
                }
                if depth == 0 {
                    break;
                }
            }
        }
        while at > 0 && (is_ident_byte(code[at - 1]) || code[at - 1] == b'?') {
            at -= 1;
        }
        let before = (0..at).rev().find(|&at| !code[at].is_ascii_whitespace());
        match before {
            Some(before) if code[before] == b'.' => at = before,
            _ => return at,
        }
    }
}

/// Every place in `code` that changes the letters of a model's name: a call of a
/// `normalize…` function with it, or a folding method on it.
fn folded_model_names(code: &[u8]) -> Vec<(usize, String)> {
    let text = |from: usize, to: usize| {
        String::from_utf8_lossy(&code[from..to])
            .split_whitespace()
            .collect::<String>()
    };
    let mut found = Vec::new();
    let mut at = 0;
    while at < code.len() {
        if !is_ident_byte(code[at]) {
            at += 1;
            continue;
        }
        let start = at;
        while at < code.len() && is_ident_byte(code[at]) {
            at += 1;
        }
        let word = std::str::from_utf8(&code[start..at]).unwrap_or_default();
        let folded = if word.starts_with("normalize") {
            let open = skip_whitespace(code, at);
            (code.get(open) == Some(&b'(')).then(|| text(open + 1, call_end(code, open)))
        } else if FOLDING_METHODS.contains(&word) && start > 0 && code[start - 1] == b'.' {
            Some(text(receiver_start(code, start - 1), start - 1))
        } else {
            None
        };
        if let Some(expression) = folded.filter(|expression| names_a_model(expression)) {
            found.push((start, expression));
        }
    }
    found
}

#[test]
fn no_code_changes_the_letters_of_a_models_name() {
    let files = scanned_files();
    let mut used = BTreeSet::new();
    let mut findings = Vec::new();
    for file in production(&files) {
        for (at, expression) in folded_model_names(&file.lexed.code) {
            if file
                .test_only
                .iter()
                .any(|&(from, to)| (from..to).contains(&at))
            {
                continue;
            }
            if let Some(fold) = FOLDS
                .iter()
                .find(|fold| **fold == (file.path, expression.as_str()))
            {
                used.insert(*fold);
                continue;
            }
            let line = file.source[..at].matches('\n').count() + 1;
            findings.push(format!("  {}:{line} folds `{expression}`", file.path));
        }
    }
    assert!(
        findings.is_empty(),
        "a model's name is compared exactly as the catalog spells it. Bring a caller's name \
         into that spelling with `catalog_spelling` instead:\n{}",
        findings.join("\n")
    );
    assert_eq!(used.len(), FOLDS.len(), "an exception is no longer needed");
}

#[test]
fn a_planted_fold_of_a_models_name_is_found() {
    for (planted, expression) in [
        ("let m = normalize(&params.model);", "&params.model"),
        ("normalize_name( model )", "model"),
        ("let m = model.trim().to_ascii_lowercase();", "model.trim()"),
        (
            "key(fact\n    .model_id\n    .as_str()\n    .to_lowercase())",
            "fact.model_id.as_str()",
        ),
        (
            "params.affinity_model().to_lowercase()",
            "params.affinity_model()",
        ),
    ] {
        let found = folded_model_names(planted.as_bytes());
        assert_eq!(found.len(), 1, "{planted}: {found:?}");
        assert_eq!(found[0].1, expression);
    }
    for harmless in [
        "normalize(&params.provider)",
        "runner.trim().to_ascii_lowercase()",
        "let model = value.to_lowercase();",
        "fn normalize_percent(value: f64) -> f64 { value }",
        "(model, value.to_lowercase())",
    ] {
        let found = folded_model_names(harmless.as_bytes());
        assert!(found.is_empty(), "{harmless}: {found:?}");
    }
}
