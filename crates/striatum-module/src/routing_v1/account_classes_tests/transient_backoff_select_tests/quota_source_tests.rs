//! What a reading means depends on whether Usage Limits can still replace it.

use super::tests::select;
use super::*;

const MINUTE: i64 = 60_000;
const DAY: i64 = 24 * 60 * MINUTE;

pub(super) fn reading(age_ms: i64, used: f64) {
    let at = NOW as i64 - age_ms;
    let stamp = |ms: i64| crate::account_selection::rfc3339(ms);
    let body = serde_json::to_vec(&json!({"result":[{
        "provider":"codex","apiProvider":"openai","account":ACCOUNT,"source":"vault",
        "fetchedAt":stamp(at),
        "usage":{
            "primary":{"usedPercent":used,"windowMinutes":300,"resetsAt":stamp(at + 300 * MINUTE)},
            "secondary":{"usedPercent":used,"windowMinutes":10_080,"resetsAt":stamp(at + 7 * DAY)}
        }
    }],"completeProviders":["codex"]}))
    .unwrap();
    let mut state = crate::account_quota::AccountQuotaState::default();
    crate::account_quota::apply_usage_reply(&mut state, &body, at).unwrap();
    *crate::ACCOUNT_QUOTA.get().unwrap().lock().unwrap() = state;
}

pub(super) fn quota_source(harness: &Harness, present: bool) {
    harness.set_quota_cache_for_test(crate::QuotaCache {
        source: crate::quota_cache::QuotaSource::for_test(Some(present)),
        ..Default::default()
    });
}

/// Usage Limits was removed after it stored a reading. Nothing refreshes or
/// deletes that reading, so it must not close the account's models for good.
#[tokio::test]
async fn a_reading_left_by_a_removed_quota_module_closes_no_model() {
    let _clock = crate::InjectedClock::set(NOW);
    for age in [21 * MINUTE, 3 * DAY] {
        let harness = one_account();
        let runner = harness.bind(reserved("broca"), None).await;
        let owner = harness.bind(reserved("prefrontal"), None).await;
        reading(age, 10.0);
        quota_source(&harness, false);
        let (ty, selected) = owner.call("route.select", &select()).await;
        assert_eq!(ty, FrameType::Response, "{age}: {selected}");
        assert_eq!(
            selected["result"]["route"]["model"], "gpt-6.1-terra",
            "{age}: {selected}"
        );
        let (ty, admitted) = runner
            .call("route.account_for", &admission("after-removal"))
            .await;
        assert_eq!(ty, FrameType::Response, "{age}: {admitted}");
    }
}
