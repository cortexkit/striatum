use super::*;
use cortexkit_role_routing::{observe::ResetsAtSource, pool_reset::BlockingWindow};
use cortexkit_role_routing_conformance::{PoolResetBaseline, PoolResetFixture, PoolResetOutcome};
use striatum_core::accounts::{ConfirmationSource, Fence, FenceScope, GeneralWindow, ResetTime};
use striatum_core::fence_lifetimes::QUOTA_FENCE_RECHECK_MS;
use striatum_store::AccountFenceRow;

pub(super) async fn prepare(
    subject: &KitSubject,
    input: &PoolResetFixture,
) -> Result<PoolResetBaseline, String> {
    let harness = subject.harness();
    let wall_now = crate::now_ms();
    // The kit computes its provider dates from the wall clock. Start ordinary
    // admissions earlier so a provider date falls beyond the quota recheck.
    // Continuation already has a started run and must keep its clock current.
    let now = if input.outcome == PoolResetOutcome::QuotaRefusal {
        wall_now - 10 * 60_000
    } else {
        wall_now
    };
    *harness.kit_request_now_ms.lock().unwrap() = Some(now);
    let _clock = crate::InjectedClock::set(now);
    let mut catalog = fixture::hold_catalog();
    let template = catalog
        .accounts
        .iter()
        .find(|account| account.provider == input.provider)
        .ok_or("pool reset fixture needs a subscription account template")?
        .clone();
    catalog.accounts = input
        .sign_ins
        .iter()
        .map(|sign_in| {
            let mut account = template.clone();
            account.account_id = sign_in.account_id.into();
            account.credential_id = sign_in.credential_id.into();
            account
        })
        .collect();
    subject.configure_catalog(&catalog).await?;

    let retry = match input.outcome {
        PoolResetOutcome::ConcurrencyRefusal => fill_slot(subject, input, now).await?,
        PoolResetOutcome::QuotaRefusal | PoolResetOutcome::ContinuationHold => {
            // Catalog setup installs headroom. It isn't an observation of
            // these blocks and must not contradict their provider resets.
            *crate::ACCOUNT_QUOTA.get().unwrap().lock().unwrap() =
                account_state(&catalog.accounts, false);
            let recovery_due = input.outcome == PoolResetOutcome::QuotaRefusal
                && input.sign_ins.iter().all(|sign_in| {
                    sign_in
                        .blocking_windows
                        .iter()
                        .all(|window| provider_reset(window).is_none())
                });
            let observed_at = if recovery_due {
                now as i64 - QUOTA_FENCE_RECHECK_MS - 1
            } else {
                now as i64
            };
            install_blocks(&harness, input, observed_at)?;
            if !input.count_known {
                // The cached credential listing needs to be read again.
                // Its known accounts can still carry standing quota fences.
                harness.credentials().lock().unwrap().reread_listing();
            }
            if recovery_due {
                reserve_due_checks(&harness, now)
            } else {
                quota_baseline(input, now)
            }
        }
        other => return Err(format!("unsupported pool reset outcome {other:?}")),
    };
    Ok(PoolResetBaseline::new(Some(retry)))
}

fn install_blocks(harness: &Harness, input: &PoolResetFixture, at: i64) -> Result<(), String> {
    let mut fences = BTreeMap::new();
    for sign_in in &input.sign_ins {
        for window in &sign_in.blocking_windows {
            // Two credentials for one account see the same provider window.
            fences.insert((sign_in.account_id, window.limit_window), window);
        }
    }
    let rows = fences
        .into_iter()
        .map(|((account, _), window)| fence_row(input.provider, account, window, at))
        .collect::<Result<Vec<_>, _>>()?;
    harness
        .store()
        .account_transaction(|tx| {
            for sign_in in input.sign_ins.iter().filter(|sign_in| !sign_in.usable) {
                tx.record_account_eligibility(&striatum_store::AccountEligibilityFact {
                    provider: input.provider.into(),
                    credential_id: sign_in.credential_id.into(),
                    model: input.model.into(),
                    listing_fingerprint: None,
                    code: "model_not_on_account".into(),
                    observed_at: at,
                })?;
            }
            for row in &rows {
                tx.insert_fence(row)?;
            }
            Ok(())
        })
        .map_err(|error| error.to_string())
}

fn reserve_due_checks(harness: &Arc<Harness>, now: u64) -> u64 {
    // Let a competing selection reserve the due checks after admission has
    // prepared its roster. The probe reservation gives admission a retry
    // deadline without supplying any dates for the original quota fences.
    let harness = Arc::downgrade(harness);
    account_selection::admission::after_roster_prepared("pool-reset-admission", move || {
        let Some(harness) = harness.upgrade() else {
            return;
        };
        let credentials = harness.credentials();
        let mut selection = account_selection::ClassContext::load(
            harness.store(),
            &credentials,
            harness.operator_config(),
            crate::ACCOUNT_QUOTA.get(),
            now as i64,
        )
        .unwrap();
        selection
            .reserve_selection_probes(harness.store(), &credentials)
            .unwrap();
        *harness.kit_selection_probes.lock().unwrap() = Some(selection);
    });
    now + 120_000
}

fn provider_reset(window: &BlockingWindow<'_>) -> Option<u64> {
    matches!(
        window.resets_at_source,
        Some(ResetsAtSource::Header | ResetsAtSource::Body)
    )
    .then_some(window.resets_at_ms)
    .flatten()
}

fn fence_row(
    provider: &str,
    account: &str,
    window: &BlockingWindow<'_>,
    now: i64,
) -> Result<AccountFenceRow, String> {
    let scope = FenceScope::General(match window.limit_window {
        "five_hour" => GeneralWindow::FiveHour,
        "seven_day" => GeneralWindow::SevenDay,
        other => return Err(format!("unsupported pool reset window {other}")),
    });
    let reset = provider_reset(window);
    let fence = Fence {
        account_id: account.into(),
        pool: Some(scope.clone().into()),
        recovery_set: Vec::new(),
        observed_at_ms: now,
        reset: reset.map_or(ResetTime::Missing, |at| ResetTime::At(at as i64)),
        retry_hint_ms: window
            .resets_at_ms
            .filter(|_| reset.is_none())
            .map(|at| at as i64),
        source: ConfirmationSource::BrocaAccountLimit,
    };
    Ok(AccountFenceRow {
        fence_id: format!("kit-pool-reset-{account}-{}", window.limit_window),
        provider: provider.into(),
        account_id: account.into(),
        scope_json: serde_json::to_string(&scope).unwrap(),
        fence_json: serde_json::to_string(&fence).unwrap(),
        source: "broca_limit_exhausted".into(),
        observed_at: now,
        principal: format!(
            "reserved:{}",
            fixture::RUNNER_ONE.trim_start_matches("reserved:")
        ),
        admission_id: None,
        observation_id: None,
        created_at: now,
        cleared_at: None,
        cleared_reason: None,
    })
}

fn quota_baseline(input: &PoolResetFixture, now: u64) -> u64 {
    let next_recheck = now + QUOTA_FENCE_RECHECK_MS as u64;
    input
        .sign_ins
        .iter()
        .filter(|sign_in| sign_in.usable)
        .filter_map(|sign_in| {
            sign_in
                .blocking_windows
                .iter()
                .map(provider_reset)
                .collect::<Option<Vec<_>>>()?
                .into_iter()
                .max()
        })
        .fold(next_recheck, u64::min)
}

async fn fill_slot(
    subject: &KitSubject,
    input: &PoolResetFixture,
    now: u64,
) -> Result<u64, String> {
    let account = input
        .sign_ins
        .first()
        .ok_or("concurrency fixture needs an account to fill")?
        .account_id;
    subject.configure_account_concurrency(account, 1).await?;
    let runner = subject
        .harness()
        .bind(reserved(fixture::RUNNER_ONE), None)
        .await;
    let (frame, body) = runner
        .call(
            "route.account_for",
            &json!({"provider":input.provider, "model":input.model,
                "admission_id":"pool-reset-holder", "conversation_key":"pool-reset-holder"}),
        )
        .await;
    if frame != FrameType::Response || body["result"]["account"]["account_id"] != account {
        return Err(format!(
            "could not fill the fixture's concurrency slot: {body}"
        ));
    }
    // A held slot is rechecked in 30 seconds; quota is not part of this wait.
    Ok(now + 30_000)
}

#[tokio::test]
async fn undated_fences_preserve_the_null_retry_without_a_reserved_probe() {
    let now = crate::now_ms();
    let _clock = crate::InjectedClock::set(now);
    let subject = KitSubject::for_suite("undated-pool-reset");
    let provider = fixture::SUBSCRIPTION_PROVIDER;
    let mut catalog = fixture::hold_catalog();
    catalog.accounts.retain(|account| {
        account.provider == provider
            && matches!(account.account_id.as_str(), "account-1" | "account-2")
    });
    assert_eq!(catalog.accounts.len(), 2);
    subject.configure_catalog(&catalog).await.unwrap();
    let harness = subject.harness();
    *crate::ACCOUNT_QUOTA.get().unwrap().lock().unwrap() = account_state(&catalog.accounts, false);
    let rows = [
        ("account-1", Some(ResetsAtSource::RetryAfter)),
        ("account-2", None),
    ]
    .map(|(account, source)| {
        let window = BlockingWindow::new("five_hour", Some(now + 300_000), source);
        fence_row(provider, account, &window, now as i64).unwrap()
    });
    harness
        .store()
        .account_transaction(|tx| {
            for row in &rows {
                tx.insert_fence(row)?;
            }
            Ok(())
        })
        .unwrap();
    let runner = harness.bind(reserved(fixture::RUNNER_ONE), None).await;
    let (frame, body) = runner
        .call(
            "route.account_for",
            &json!({"provider":provider,"model":"model-c",
        "admission_id":"undated-pool-reset", "conversation_key":"undated-pool-reset"}),
        )
        .await;
    assert_eq!(frame, FrameType::Error, "{body}");
    assert_eq!(body["code"], "account_pool_exhausted", "{body}");
    assert_eq!(
        body["detail"].get("reset_at_ms"),
        Some(&Value::Null),
        "{body}"
    );
    assert_eq!(
        body["detail"]["pool_reset"],
        json!({"accounts":2}),
        "{body}"
    );
}
