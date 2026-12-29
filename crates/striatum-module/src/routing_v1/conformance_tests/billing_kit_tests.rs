use super::*;

const CONSOLE: &str = "fixture-billing-console";

#[tokio::test]
async fn role_describe_advertises_billing_continuation_once() {
    let harness = Harness::new("describe-billing");
    let reader = harness.bind(reserved(fixture::CONSUMER), None).await;
    let (frame, describe) = reader.call("role.describe", &json!({})).await;
    assert_eq!(frame, FrameType::Response, "{describe}");
    let capabilities = describe["result"]["capabilities"].as_array().unwrap();
    assert_eq!(
        capabilities
            .iter()
            .filter(
                |value| **value == cortexkit_role_routing::capabilities::ACCOUNT_CONTINUE_BILLING
            )
            .count(),
        1,
        "live router must declare billing continuation exactly once"
    );
}

pub(super) fn capture(method: &str, params: &Value, reply: &Frame) {
    let body: Value = serde_json::from_slice(&reply.body).unwrap();
    println!(
        "billing-continuation-sample {}",
        json!({
            "request":{"method":method,"params":params},
            "reply":{"frame":format!("{:?}", reply.header.ty),"body":body}
        })
    );
}

pub(super) fn console_credit(credential: &str, cents: i64) -> Result<(), String> {
    let now = account_selection::now_ms();
    let organization = format!("fixture-console-{credential}");
    let reply = json!({
        "result":[{
            "provider":CONSOLE, "account":organization, "source":"vault",
            "fetchedAt":account_selection::rfc3339(now),
            "spend":[{
                "id":"fixture-credit", "label":"Console credit", "funding":"purchased",
                "basis":"reported", "expiresAt":account_selection::rfc3339(now + 600_000),
                "remaining":{"minor":cents,"exponent":2,"unit":"USD"}
            }]
        }],
        "completeProviders":[CONSOLE]
    });
    let mut quota = crate::ACCOUNT_QUOTA.get().unwrap().lock().unwrap();
    quota
        .credential_orgs
        .insert(credential.into(), organization);
    account_quota::apply_provider_reply(
        &mut quota,
        CONSOLE,
        &serde_json::to_vec(&reply).unwrap(),
        now,
    )
    .map_err(|error| error.to_string())?;
    if account_quota::console_credit::live_total_micros(&quota, credential, now)
        != Some(cents * 10_000)
    {
        return Err(format!(
            "fixture balance was not published for {credential}"
        ));
    }
    Ok(())
}

pub(super) fn restore_credit(harness: &Harness, credential: &str) -> Result<(), String> {
    let now = account_selection::now_ms();
    let blocks =
        crate::account_state::published(harness.store(), now).map_err(|error| error.to_string())?;
    let refusals = blocks
        .report_credential_refusals()
        .map_err(|error| error.to_string())?;
    if !refusals.iter().any(|row| {
        row.credential_id == credential && row.console_credit_micros_at_refusal == Some(0)
    }) {
        return Err(format!(
            "no empty-balance block to recover for {credential}"
        ));
    }

    console_credit(credential, 100)?;
    let quota = crate::ACCOUNT_QUOTA.get().unwrap().lock().unwrap().clone();
    let accounts = harness
        .credentials()
        .lock()
        .unwrap()
        .quota_account_ids(&quota);
    let route_fences = blocks
        .report_route_fences(now)
        .map_err(|error| error.to_string())?;
    let kept = account_selection::block_recovery::refresh_credential_quota_holds(
        harness.store(),
        &accounts,
        &quota,
        &harness.operator_config(),
        refusals,
        &route_fences,
        now,
    )
    .map_err(|error| error.to_string())?;
    if kept.iter().any(|row| row.credential_id == credential) {
        return Err(format!(
            "top-up did not clear the global block for {credential}"
        ));
    }
    Ok(())
}
