use cortexkit_causes::{CauseList, Causes, Group};
use cortexkit_role_routing::errors::Refusal;
use serde_json::{json, Value as Json};

use super::*;

pub(crate) fn entry(code: &str, group: &str) -> Json {
    json!({"code":code,"group":group})
}

/// Check the exact added array and the old reader's view before testing the
/// stripped reply against the original full body at the call site.
pub(crate) fn paired(label: &str, mut after: Json, expected: Json, created_detail: bool) -> Json {
    let before_strip = after.clone();
    let new_reader: Refusal = serde_json::from_value(after.clone()).unwrap();
    let detail = after["detail"].as_object_mut().unwrap();
    let array = detail.remove("causes").expect("missing causes");
    assert_eq!(array, expected, "{label}");
    let entries: Causes = serde_json::from_value(array).unwrap();
    let store_list =
        CauseList::parse(striatum_store::SqliteRouteStateStore::shared_causes_json_for_test())
            .unwrap();
    for cause in entries {
        cause.check().unwrap();
        if cause.module.as_deref() == Some("cortexkit-store") {
            store_list.allows(&cause).unwrap();
        } else {
            assert!(cause.started.is_none());
            crate::causes::registered_list().allows(&cause).unwrap();
        }
    }
    if created_detail {
        assert!(detail.is_empty(), "{detail:?}");
        after.as_object_mut().unwrap().remove("detail");
    }
    let old_reader: Refusal = serde_json::from_value(after.clone()).unwrap();
    assert_eq!(new_reader.code, old_reader.code);
    assert_eq!(new_reader.message, old_reader.message);
    assert_eq!(new_reader.wait_until_ms(), old_reader.wait_until_ms());
    let mut new_detail = new_reader.detail;
    assert_eq!(new_detail.remove("causes"), Some(expected));
    assert_eq!(new_detail, old_reader.detail);
    println!("sample {label} before={after} after={before_strip}");
    after
}

/// Compare response bytes, including member order and escaping. Remove only
/// the exact field checked by `paired`, never re-encode the old reply.
pub(crate) fn paired_bytes(
    label: &str,
    body: &[u8],
    reply: Json,
    expected: Json,
) -> (Json, Vec<u8>) {
    let legacy = paired(label, reply, expected.clone(), false);
    let raw = std::str::from_utf8(body).unwrap();
    let (field, replacement) = if legacy["detail"] == json!({}) {
        (format!("{{\"causes\":{expected}}}"), "{}")
    } else {
        (format!("\"causes\":{expected},"), "")
    };
    assert_eq!(raw.matches(&field).count(), 1, "{label}: {raw}");
    (legacy, raw.replacen(&field, replacement, 1).into_bytes())
}

#[test]
fn common_entries_have_canonical_bytes_and_allowed_values() {
    for (definition, code, group) in [
        (&LOADING_DATA, "loading_data", "wait"),
        (&LOADING_SETTINGS, "loading_settings", "wait"),
        (&CATALOG_WITHDRAWN, "catalog_withdrawn", "wait"),
        (&CATALOG_UNREADABLE, "catalog_unreadable", "defect"),
        (&CATALOG_RELOADING, "catalog_reloading", "wait"),
        (&CATALOG_NOT_CONFIRMED, "catalog_not_confirmed", "wait"),
        (&CATALOG_UNREACHABLE, "catalog_unreachable", "connection"),
        (&LOGINS_LOADING, "logins_loading", "wait"),
        (&LOGINS_STALE, "logins_stale", "connection"),
        (&LOGINS_MISSING, "logins_missing", "sign_in"),
        (&PRICES_PENDING, "prices_pending", "wait"),
    ] {
        let cause = local_cause(definition, []).unwrap();
        cause.check().unwrap();
        crate::causes::registered_list().allows(&cause).unwrap();
        assert_eq!(
            serde_json::to_string(&cause).unwrap(),
            format!(r#"{{"code":"{code}","group":"{group}"}}"#)
        );
    }
    let path = std::path::Path::new("test-settings.jsonc");
    let rejected = crate::managed_settings::Problem::rejected(path, &["invalid value".into()]);
    let withheld = crate::managed_settings::Problem::Withheld {
        reason: "not available".into(),
    };
    for (problem, code, group) in [
        (rejected, "settings_invalid", "settings"),
        (withheld, "settings_not_delivered", "connection"),
    ] {
        for (has_previous, previous) in [(true, "kept"), (false, "none")] {
            let cause = problem.typed_cause(has_previous).unwrap();
            cause.check().unwrap();
            crate::causes::registered_list().allows(&cause).unwrap();
            assert_eq!(
                serde_json::to_string(&cause).unwrap(),
                format!(
                    r#"{{"code":"{code}","group":"{group}","values":{{"previous":"{previous}"}}}}"#
                )
            );
        }
    }
    for category in ["llm-gateway", "llm-provider", "media-provider"] {
        let cause = keys_withheld(category).unwrap();
        cause.check().unwrap();
        crate::causes::registered_list().allows(&cause).unwrap();
        assert_eq!(
            serde_json::to_string(&cause).unwrap(),
            format!(
                r#"{{"code":"keys_withheld","group":"permission","values":{{"category":"{category}"}}}}"#
            )
        );
    }
    assert!(local_cause(&KEYS_WITHHELD, []).is_none());
    assert!(keys_withheld("unlisted-category").is_none());
}

#[test]
fn account_detail_keeps_whole_multibyte_reason_lists() {
    let cause =
        |text| Cause::new("fixture_wait", Group::WAIT).with_value("label", Value::quote(text));
    for (total, suffix) in [(256, ""), (257, "x")] {
        let causes = merge(
            [
                cause(format!("{}{suffix}", "é".repeat(55))),
                cause("a".repeat(5)),
            ],
            None,
        )
        .unwrap();
        let mut detail = json!({"retry_after_ms":17}).as_object().unwrap().clone();
        crate::causes::attach_to_fields(&mut detail, Some(&causes));
        let array = detail["causes"].clone();
        let compact = serde_json::to_string(&array).unwrap();
        assert_eq!(compact.len(), total);
        assert!(compact.chars().count() < 256);
        assert_eq!(array, json!(causes));
        assert_eq!(detail["retry_after_ms"], json!(17));
    }
}

#[tokio::test]
async fn unavailable_billing_state_is_not_pending_prices() {
    use crate::broca_credentials::{billing_readiness, BillingReadiness};
    use std::{sync::Mutex, time::Duration};
    let credentials = std::sync::Arc::new(Mutex::new(crate::BrocaCredentials::default()));
    assert_eq!(
        billing_readiness(&credentials, Duration::ZERO).await,
        BillingReadiness::Pending
    );
    assert!(std::panic::catch_unwind(|| {
        let _guard = credentials.lock().unwrap();
        panic!("synthetic failure while holding credential state");
    })
    .is_err());
    assert_eq!(
        billing_readiness(&credentials, Duration::ZERO).await,
        BillingReadiness::Unknown
    );
}
