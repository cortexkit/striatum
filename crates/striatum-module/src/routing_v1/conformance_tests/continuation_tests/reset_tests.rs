use super::*;

mod resetless_probe_tests;

const NOW: u64 = 1_796_747_556_459;
const OWN_RESET: u64 = 1_796_788_800_000;
const MAIN_RESET: u64 = 1_796_824_800_000;
const OLD_LIMIT_REPORT: u64 = 1_796_245_003_000;
const OLD_LIMIT_RESET: u64 = 1_796_666_400_000;
const PROVIDER: &str = "anthropic";
const MODEL: &str = "claude-haiku-5-5";
const CONVERSATION: &str = "head-conversation";
const OWN: &str = "oauth:anthropic:own";
const RECOVERED: &str = "oauth:anthropic:recovered";
const ACCOUNTS: [(&str, &str, usize, Option<u64>); 6] = [
    ("own", OWN, 22, None),
    ("main", "oauth:anthropic", 2, Some(MAIN_RESET)),
    (
        "second",
        "oauth:anthropic:second",
        4,
        Some(1_797_012_000_000),
    ),
    ("third", "oauth:anthropic:third", 3, Some(1_796_936_400_000)),
    (
        "fourth",
        "oauth:anthropic:fourth",
        3,
        Some(1_796_936_400_000),
    ),
    ("recovered", RECOVERED, 2, None),
];

fn candidate(account: &str, credential: &str) -> Value {
    json!({"account_id":account,"credential_id":credential})
}

async fn observe_history(runner: &Route, recovered_reset: Option<u64>) {
    for (account, credential, reports, reset) in ACCOUNTS {
        let reset = if credential == RECOVERED {
            recovered_reset
        } else {
            reset
        };
        let admission = format!("history-{account}");
        let conversation = if credential == OWN {
            CONVERSATION
        } else {
            &admission
        };
        let admitted = result(runner.call("route.account_for", &json!({
            "provider":PROVIDER,"model":MODEL,
            "admission_id":admission,"conversation_key":conversation,
            "candidates":{"view_digest":account,"accounts":[candidate(account, credential)]}
        })).await);
        assert_eq!(
            admitted["account"]["credential_id"], credential,
            "{admitted}"
        );
        for i in 0..reports {
            let kind = if i == 0 {
                "admission_started"
            } else if i == reports - 1 && reset.is_some() {
                "account_limit_exhausted"
            } else {
                "attempt"
            };
            let mut body = json!({"event_id":format!("{admission}-{i}"),"kind":kind,
                "admission_id":admission,"run_id":admission,
                "served_account_id":account,"credential_id":credential});
            if kind == "account_limit_exhausted" {
                let reset = reset.unwrap();
                body["limit_window"] = json!("seven_day");
                body["observed_at_ms"] = json!(if reset == OLD_LIMIT_RESET {
                    OLD_LIMIT_REPORT
                } else {
                    NOW
                });
                body["resets_at_ms"] = json!(reset);
                body["resets_at_source"] = json!("body");
            }
            let reply = result(runner.call("route.account_observe", &body).await);
            assert_eq!(reply["observation"]["bound"], true, "{reply}");
        }
    }
}

fn haiku_catalog<'a>(accounts: impl Iterator<Item = (&'a str, &'a str)>) -> Catalog {
    let mut catalog = fixture::continue_catalog();
    catalog
        .models
        .retain(|model| model.route_key() == fixture::HOLD_FIRST);
    catalog.models[0].provider = PROVIDER.into();
    catalog.models[0].model = MODEL.into();
    catalog
        .runners
        .retain(|runner| runner.module == fixture::RUNNER_ONE);
    catalog.runners[0].module = "broca".into();
    catalog.runners[0].route_keys = vec![catalog.models[0].route_key()];
    let template = catalog
        .accounts
        .iter()
        .find(|a| a.account_id == "account-1")
        .unwrap();
    catalog.accounts = accounts
        .map(|(account, credential)| {
            let mut row = template.clone();
            row.provider = PROVIDER.into();
            row.serves = vec![PROVIDER.into()];
            row.account_id = account.into();
            row.credential_id = credential.into();
            row
        })
        .collect();
    catalog
}

async fn weekly_pause(recovered_reset: Option<u64>, own_reset: u64) -> (KitSubject, Route, Value) {
    let subject = KitSubject {
        observe_blocks: Mutex::new(false),
        media: Mutex::new(Default::default()),
        harness: Mutex::new(Harness::new("continue-no-quota")),
    };
    let catalog = haiku_catalog(
        ACCOUNTS
            .iter()
            .map(|&(account, credential, _, _)| (account, credential)),
    );
    let harness = subject.harness();
    install_catalog_with(&harness, &catalog, Harness::install_facts, false);
    let runner = harness.bind(reserved("broca"), None).await;
    observe_history(&runner, recovered_reset).await;

    let candidates: Vec<_> = ACCOUNTS
        .iter()
        .map(|(account, credential, _, _)| candidate(account, credential))
        .collect();
    let admitted = result(
        runner
            .call(
                "route.account_for",
                &json!({
                    "provider":PROVIDER,"model":MODEL,"head_turn":true,
                    "admission_id":"run","conversation_key":CONVERSATION,
                    "candidates":{"view_digest":"runner-vault","accounts":candidates}
                }),
            )
            .await,
    );
    assert_eq!(admitted["account"]["credential_id"], OWN, "{admitted}");
    assert_eq!(admitted["reason"]["code"], "sticky_hit", "{admitted}");
    result(
        runner
            .call(
                "route.account_observe",
                &json!({"event_id":"started",
        "kind":"admission_started","admission_id":"run","run_id":"run"}),
            )
            .await,
    );
    let request = json!({"mode":"continue","head_turn":true,"run_id":"run","admission_id":"run",
        "conversation_key":CONVERSATION,"previous_decision_id":admitted["reason"]["decision_id"],
        "selection_id":"selection","exhausted":{"credential_id":OWN,"account":"own",
        "limit_window":"seven_day","observed_at_ms":NOW,"resets_at_ms":own_reset,
        "retry_after_s":(own_reset - NOW)/1000}});
    (subject, runner, request)
}

#[tokio::test]
async fn weekly_hold_includes_the_paused_accounts_earlier_reset() {
    let _clock = crate::InjectedClock::set(NOW);
    let (_subject, runner, request) = weekly_pause(Some(MAIN_RESET + 7_200_000), OWN_RESET).await;
    let answer = result(runner.call("route.account_for", &request).await);
    assert_eq!(answer["kind"], "hold", "{answer}");
    assert_eq!(answer["until_ms"], OWN_RESET, "{answer}");
}

#[tokio::test]
async fn weekly_hold_does_not_request_sign_in() {
    let _clock = crate::InjectedClock::set(NOW);
    let (_subject, runner, request) = weekly_pause(Some(MAIN_RESET + 7_200_000), OWN_RESET).await;
    let answer = result(runner.call("route.account_for", &request).await);
    assert_eq!(answer["kind"], "hold", "{answer}");
    assert_eq!(answer["routing_code"], "account_pool_exhausted", "{answer}");
}

#[tokio::test]
async fn held_run_can_ask_again_at_its_own_reset() {
    let _clock = crate::InjectedClock::set(NOW);
    let (_subject, runner, mut request) =
        weekly_pause(Some(MAIN_RESET + 7_200_000), OWN_RESET).await;
    let answer = result(runner.call("route.account_for", &request).await);
    assert_eq!(answer["kind"], "hold", "{answer}");

    let _after_reset = crate::InjectedClock::set(OWN_RESET);
    request["selection_id"] = json!("after-own-reset");
    let answer = result(runner.call("route.account_for", &request).await);
    assert_eq!(answer["kind"], "offer", "{answer}");
    assert_eq!(answer["credential_id"], OWN, "{answer}");
    assert_eq!(
        answer["account"], request["exhausted"]["account"],
        "{answer}"
    );
}

#[tokio::test]
async fn weekly_hold_still_uses_another_accounts_reset_when_earlier() {
    let _clock = crate::InjectedClock::set(NOW);
    let (_subject, runner, request) =
        weekly_pause(Some(MAIN_RESET + 7_200_000), MAIN_RESET + 3_600_000).await;
    let answer = result(runner.call("route.account_for", &request).await);
    assert_eq!(answer["kind"], "hold", "{answer}");
    assert_eq!(answer["until_ms"], MAIN_RESET, "{answer}");
}

#[tokio::test]
async fn weekly_continuation_can_offer_a_login_without_a_quota_reading_when_listed_by_runner() {
    let _clock = crate::InjectedClock::set(NOW);
    let (_subject, runner, request) = weekly_pause(None, OWN_RESET).await;
    let answer = result(runner.call("route.account_for", &request).await);
    assert_eq!(answer["kind"], "offer", "{answer}");
    assert_eq!(answer["credential_id"], RECOVERED, "{answer}");
}

#[tokio::test]
async fn weekly_continuation_offers_one_of_four_active_haiku_logins_without_readings() {
    let accounts = [
        ("a", "oauth:anthropic:a"),
        ("b", "oauth:anthropic:b"),
        ("c", "oauth:anthropic:c"),
        ("d", "oauth:anthropic:d"),
        ("e", "oauth:anthropic:e"),
        ("f", "oauth:anthropic:f"),
        ("g", "oauth:anthropic:g"),
    ];
    let (own, own_credential) = accounts[0];
    let reset = NOW + 21 * 3_600_000;
    for (continue_at, head_turn) in [(NOW, true), (NOW + 15 * 60_000 + 1, false)] {
        let _clock = crate::InjectedClock::set(NOW);
        let harness = Harness::new("continue-haiku-no-readings");
        let catalog = haiku_catalog(accounts[..5].iter().copied());
        install_catalog_with(&harness, &catalog, Harness::install_facts, false);
        let runner = harness.bind(reserved("broca"), None).await;
        let candidates: Vec<_> = accounts
            .iter()
            .map(|&(account, id)| candidate(account, id))
            .collect();
        let admitted = result(runner.call("route.account_for", &json!({
            "provider":PROVIDER,"model":MODEL,"admission_id":"run",
            "conversation_key":CONVERSATION,"head_turn":head_turn,"warm_credential":own_credential,
            "candidates":{"view_digest":"runner-vault","accounts":candidates}
        })).await);
        assert_eq!(
            admitted["account"]["credential_id"], own_credential,
            "{admitted}"
        );
        result(runner.call("route.account_observe", &json!({
            "kind":"admission_started","event_id":"started","admission_id":"run","run_id":"run",
        })).await);
        result(runner.call("route.account_observe", &json!({
            "kind":"account_limit_exhausted","event_id":"weekly-limit","admission_id":"run",
            "run_id":"run","served_account_id":own,"credential_id":own_credential,
            "limit_window":"seven_day","observed_at_ms":NOW,"resets_at_ms":reset,"resets_at_source":"header"
        })).await);

        let _continuing = crate::InjectedClock::set(continue_at);
        let answer = result(runner.call("route.account_for", &json!({
            "mode":"continue","head_turn":head_turn,"run_id":"run","admission_id":"run",
            "conversation_key":CONVERSATION,"previous_decision_id":admitted["reason"]["decision_id"],
            "selection_id":"continue-weekly-limit","exhausted":{"account":own,"credential_id":own_credential,
                "limit_window":"seven_day","observed_at_ms":NOW,"resets_at_ms":reset}
        })).await);
        assert_eq!(answer["kind"], "offer", "head_turn={head_turn}: {answer}");
        assert!(
            accounts[1..5].iter().any(|&(account, id)| {
                answer["account"] == account && answer["credential_id"] == id
            }),
            "{answer}"
        );
    }
}

#[tokio::test]
async fn weekly_continuation_offers_a_login_after_its_own_fence_reset() {
    let _clock = crate::InjectedClock::set(NOW);
    let (_subject, runner, request) = weekly_pause(Some(OLD_LIMIT_RESET), OWN_RESET).await;
    let answer = result(runner.call("route.account_for", &request).await);
    assert_eq!(answer["kind"], "offer", "{answer}");
    assert_eq!(answer["credential_id"], RECOVERED, "{answer}");
}
