use super::*;

/// A loaded catalog with accounts, a head picker and a started run that can
/// ask for a continuation.
struct Ready {
    harness: Arc<Harness>,
    runner: Route,
    caller: Route,
    person: Route,
    continuation: Value,
    admitted: Value,
    trust: Arc<CatalogTrust>,
}

impl Ready {
    async fn new(id: Option<&str>) -> Self {
        let (harness, runner, continuation, admitted) = continuation_tests::limits_sample().await;
        install_head_snapshot(&harness);
        harness.credentials().lock().unwrap().stamp_trust(id);
        let trust = install_trust(&harness);
        let caller = harness.bind(reserved(fixture::CONSUMER), None).await;
        let person = harness.bind(json!({"kind":"direct"}), None).await;
        Self {
            harness,
            runner,
            caller,
            person,
            continuation,
            admitted,
            trust,
        }
    }

    fn admission(id: &str) -> Value {
        json!({"provider":fixture::SUBSCRIPTION_PROVIDER,"model":"model-c",
            "admission_id":id,"conversation_key":id,"initial_input_bytes":4096})
    }

    /// Every operation that chooses, each with a request that succeeds.
    async fn choose(&self, id: &str) -> Vec<(&'static str, (FrameType, Value))> {
        let consumer = fixture::SUMMARY;
        let mut replies = Vec::new();
        for (op, params) in [
            (
                "route.select",
                json!({"consumer":consumer,"requirements":{"iq":0}}),
            ),
            (
                "route.select_panel",
                json!({"consumer":consumer,"class":"audit"}),
            ),
            (
                "route.media_choices",
                json!({"consumer":consumer,"kind":"image"}),
            ),
            (
                "route.head_choices",
                json!({"runner_module":fixture::RUNNER_ONE}),
            ),
        ] {
            replies.push((op, self.caller.call(op, &params).await));
        }
        let mut continuation = self.continuation.clone();
        continuation["selection_id"] = json!(id);
        for (label, params) in [
            ("route.account_for", Self::admission(id)),
            ("route.account_for (continue)", continuation),
        ] {
            replies.push((label, self.runner.call("route.account_for", &params).await));
        }
        replies
    }

    /// The other calls that return a choice or a price.
    async fn price(&self) -> Vec<(&'static str, (FrameType, Value))> {
        let consumer = fixture::SUMMARY;
        let mut replies = Vec::new();
        for (op, params) in [
            ("route.select", json!({"consumer":consumer,"kind":"search"})),
            (
                "route.select_engine",
                json!({"consumer":consumer,"kind":"transcribe"}),
            ),
            (
                "route.select_panel",
                json!({"consumer":consumer,"class":"audit","estimate":true}),
            ),
            ("route.ladder_choices", json!({"consumer":consumer})),
            ("route.what_if", json!({"consumer":consumer})),
            ("route.consumer_models", json!({"consumer":consumer})),
            (
                "route.budget_quote",
                json!({"decisions":[self.continuation["previous_decision_id"]]}),
            ),
        ] {
            let caller = if op == "route.what_if" {
                &self.person
            } else {
                &self.caller
            };
            let label = if op == "route.select" {
                "route.select (engine)"
            } else {
                op
            };
            replies.push((label, caller.call(op, &params).await));
        }
        for (label, params) in [
            (
                "route.account_for (reassign without a pin)",
                json!({"mode":"reassign"}),
            ),
            (
                "route.account_for",
                json!({"fork_of":{"admission_id":"admission"}}),
            ),
            (
                "route.account_for",
                json!({"caller":{"runner":fixture::RUNNER_ONE}}),
            ),
        ] {
            let mut body = Self::admission("other-form");
            for (key, value) in params.as_object().unwrap() {
                body[key] = value.clone();
            }
            replies.push((label, self.runner.call("route.account_for", &body).await));
        }
        replies
    }

    /// Rows a choice would have added.
    fn recorded(&self) -> Vec<i64> {
        let connection = rusqlite::Connection::open(self.harness.store_path()).unwrap();
        [
            "model_route_decisions",
            "account_admission",
            "account_decision",
            "account_continue",
        ]
        .into_iter()
        .map(|table| {
            connection
                .query_row(&format!("SELECT count(*) FROM {table}"), [], |row| {
                    row.get(0)
                })
                .unwrap()
        })
        .collect()
    }
}

#[tokio::test]
async fn a_verified_file_with_the_loaded_id_lets_every_choice_through() {
    for (file, id) in [
        (sample!("verified-file"), Some(VERIFIED)),
        // The upgrade: a copy stored before ids, and trust unchanged since.
        (sample!("upgraded-file"), None),
    ] {
        let ready = Ready::new(id).await;
        ready.trust.put(Some(file));
        for (op, (ty, reply)) in ready.choose("verified").await {
            assert_eq!(ty, FrameType::Response, "{op} {id:?}: {reply}");
        }
    }
}

#[tokio::test]
async fn a_withdrawn_or_unreadable_file_refuses_every_choice_and_price() {
    let ready = Ready::new(Some(VERIFIED)).await;
    let before = ready.recorded();
    ready.trust.put(Some(sample!("withdrawn-file")));
    for (op, reply) in ready.choose("withdrawn").await {
        println!("{op}");
        assert_withdrawn(&reply, "withdrawn", expects_cause(op));
    }
    for (op, reply) in ready.price().await {
        println!("{op}");
        assert_withdrawn(&reply, "withdrawn", expects_cause(op));
    }
    let invalid = ready
        .caller
        .call(
            "route.select",
            &json!({"consumer":fixture::SUMMARY,"requirements":{"iq":0},
        "concurrency_slots":[{"key":"test","running":0,"limit":1,"unknown_field":true}]}),
        )
        .await;
    assert_withdrawn(&invalid, "withdrawn", false);
    for bytes in [
        b"{".to_vec(),
        String::from_utf8(sample!("verified-file").to_vec())
            .unwrap()
            .replace("verified", "paused")
            .into_bytes(),
        String::from_utf8(sample!("verified-file").to_vec())
            .unwrap()
            .replace("/v1", "/v2")
            .into_bytes(),
    ] {
        ready.trust.put(Some(&bytes));
        for (op, reply) in ready.choose("unknown").await {
            println!("{op}");
            assert_withdrawn(&reply, "unknown", expects_cause(op));
        }
    }
    ready.trust.put_directory();
    for (op, reply) in ready.choose("unreadable").await {
        assert_withdrawn(&reply, "unknown", expects_cause(op));
    }
    assert_eq!(ready.recorded(), before, "a refused call recorded a choice");
}

fn expects_cause(label: &str) -> bool {
    matches!(label, "route.select" | "route.account_for")
}

#[tokio::test]
async fn a_different_id_refuses_every_choice_and_wakes_the_refresh() {
    for (file, id) in [
        (sample!("recovered-file"), Some(VERIFIED)),
        (sample!("restored-file-after"), Some(RECOVERED)),
        // Trust changed since this copy without an id was stored.
        (sample!("recovered-file"), None),
    ] {
        let ready = Ready::new(id).await;
        ready.trust.put(Some(file));
        let wake = ready
            .harness
            .credentials()
            .lock()
            .unwrap()
            .catalog_rebind_wake
            .clone();
        let _ = tokio::time::timeout(Duration::ZERO, wake.notified()).await;
        for (op, reply) in ready.choose("changed").await {
            println!("{op}");
            assert_choice_not_ready(op, &reply, "catalog_changed");
        }
        tokio::time::timeout(Duration::from_secs(5), wake.notified())
            .await
            .expect("the refused call wakes the catalog refresh");
    }
}

#[tokio::test]
async fn a_pending_first_release_ignores_an_older_stored_copy() {
    let ready = Ready::new(Some(VERIFIED)).await;
    ready.trust.put(Some(sample!("first-release-pending-file")));
    for (op, reply) in ready.choose("pending").await {
        assert_choice_not_ready(op, &reply, "first_catalog_pending");
    }
}

#[tokio::test]
async fn a_pending_first_release_without_a_copy_keeps_the_existing_answers() {
    let mut answers = Vec::new();
    for pending in [false, true] {
        let harness = Harness::new("catalog-trust-pending");
        prepare_pick(&harness);
        if pending {
            install_trust(&harness).put(Some(sample!("first-release-pending-file")));
        }
        answers.push((select(&harness).await, admit(&harness, "pending").await));
    }
    assert_eq!(answers[0], answers[1]);
    assert_eq!(answers[1].0 .1["code"], "routing_not_ready");
    assert_eq!(answers[1].1 .1["code"], "account_selection_unavailable");
}

/// A new computer has no stored model list. Until the first one arrives, a
/// model that routing doesn't know is no reason to end a message for good.
#[tokio::test]
async fn an_unknown_model_before_the_first_list_is_temporary_in_both_request_forms() {
    for caller_bearing in [false, true] {
        let harness = Harness::new("catalog-first-list");
        prepare_pick(&harness);
        assert!(harness
            .credentials()
            .lock()
            .unwrap()
            .awaiting_first_catalog());
        let mut params = admission("first-list");
        params["model"] = json!("not-loaded-yet");
        if caller_bearing {
            params["caller"] = json!({ "runner": RUNNER });
        }
        let runner = harness.bind(reserved(RUNNER), None).await;
        let (ty, reply) = runner.call("route.account_for", &params).await;
        assert_eq!(ty, FrameType::Error, "{reply}");
        assert_eq!(reply["code"], "account_selection_unavailable", "{reply}");
        assert_eq!(
            reply["message"],
            "Routing hasn't loaded its first model catalog yet. Retry in 3 seconds."
        );
        assert_eq!(reply["detail"]["retry_after_ms"], 3000, "{reply}");
    }
}

/// The model list can arrive before the vault's list of logins. Its first
/// import then skips every provider, and the next one follows a moment later.
#[tokio::test]
async fn a_provider_whose_models_are_still_loading_is_temporary_in_both_request_forms() {
    use crate::fusiform_catalog::{apply_mapped_catalog, decode_catalog_get};
    use crate::routing_v1::conformance_tests::first_release_pending_tests::release_models;
    let list = json!({"source":"models.dev", "catalog_version":123, "resolved_at_ms":1000,
        "quality_scores":{"graded_by":"operator","graded_at_ms":1000},
        "models":release_models()});
    let list = decode_catalog_get(list.to_string().as_bytes()).unwrap();
    let harness = Harness::new("catalog-before-logins");
    let no_logins = Arc::new(std::sync::Mutex::new(
        crate::broca_credentials::BrocaCredentials::default(),
    ));
    apply_mapped_catalog(harness.store(), &list, Some(&no_logins), None).unwrap();
    prepare_pick(&harness);
    {
        let before = no_logins.lock().unwrap();
        let shared = harness.credentials();
        let mut credentials = shared.lock().unwrap();
        credentials.catalog_snapshot = before.catalog_snapshot.clone();
        credentials.catalog_import_coverage = Arc::clone(&before.catalog_import_coverage);
        assert!(!credentials.awaiting_first_catalog());
    }
    let runner = harness.bind(reserved(RUNNER), None).await;
    let request = |caller_bearing: bool| {
        let mut params = admission(&format!("before-logins-{caller_bearing}"));
        if caller_bearing {
            params["caller"] = json!({ "runner": RUNNER });
        }
        params
    };
    for caller_bearing in [false, true] {
        let (ty, reply) = runner
            .call("route.account_for", &request(caller_bearing))
            .await;
        assert_eq!(ty, FrameType::Error, "{reply}");
        assert_eq!(reply["code"], "account_selection_unavailable", "{reply}");
        assert_eq!(
            reply["message"],
            "Routing is still loading this provider's models. Retry in 3 seconds."
        );
        assert_eq!(reply["detail"]["retry_after_ms"], 3000, "{reply}");
    }
    let (ty, reply) = select(&harness).await;
    assert_eq!(ty, FrameType::Error, "{reply}");
    assert_eq!(reply["code"], "routing_not_ready", "{reply}");

    // After the import, a model that the list doesn't have is a final answer.
    apply_mapped_catalog(harness.store(), &list, Some(&harness.credentials()), None).unwrap();
    for caller_bearing in [false, true] {
        let mut params = request(caller_bearing);
        params["model"] = json!("not-in-the-list");
        let (ty, reply) = runner.call("route.account_for", &params).await;
        assert_eq!(ty, FrameType::Error, "{reply}");
        assert_eq!(reply["code"], "auth_required", "{reply}");
        let (ty, reply) = runner
            .call("route.account_for", &request(caller_bearing))
            .await;
        assert_eq!(ty, FrameType::Response, "{reply}");
    }
}

#[tokio::test]
async fn an_unmapped_key_for_a_catalog_provider_without_imported_rows_needs_a_login() {
    use crate::fusiform_catalog::{apply_mapped_catalog, decode_catalog_get};
    let list = json!({"catalog_version":123, "resolved_at_ms":1000, "models":release_models()});
    let list = decode_catalog_get(list.to_string().as_bytes()).unwrap();
    let harness = Harness::new("catalog-without-mapped-logins");
    prepare_pick(&harness);
    let shared = harness.credentials();
    {
        let mut credentials = shared.lock().unwrap();
        let mut row = credentials.listed_credentials()[0].clone();
        row.provider_ids.clear();
        row.serves = vec![PROVIDER.into()];
        credentials.apply_listing(
            &ScopedCredentialListing {
                view: "unmapped-release-login".into(),
                credentials: vec![row],
                grant_tuples: crate::broca_credentials::every_permission(),
                ..Default::default()
            },
            crate::now_ms(),
        );
    }
    apply_mapped_catalog(harness.store(), &list, Some(&shared), None).unwrap();
    assert!(harness
        .store()
        .get_fact_by_route_key(KEY)
        .unwrap()
        .is_none());
    let runner = harness.bind(reserved(RUNNER), None).await;
    for with_caller in [false, true] {
        let mut params = admission(&format!("unmapped-{with_caller}"));
        if with_caller {
            params["caller"] = json!({"runner": RUNNER});
        }
        let (ty, reply) = runner.call("route.account_for", &params).await;
        assert_eq!(ty, FrameType::Error, "{reply}");
        assert_eq!(reply["code"], "auth_required", "{reply}");
        assert_eq!(
            reply["detail"]["causes"],
            json!([{"code":"login_needed","group":"sign_in"}]),
            "{reply}"
        );
        assert!(reply["detail"]["retry_after_ms"].is_null(), "{reply}");
    }
}

#[tokio::test]
async fn without_a_file_the_recorded_statuses_answer_with_the_same_rules() {
    enum Expect {
        Works,
        Withdrawn,
        Changed,
        Pending,
    }
    for (status, id, expected) in [
        (sample!("verified-status"), VERIFIED, Expect::Works),
        (sample!("withdrawn-status"), VERIFIED, Expect::Withdrawn),
        (
            sample!("first-release-pending-status"),
            VERIFIED,
            Expect::Pending,
        ),
        (sample!("recovered-status"), RECOVERED, Expect::Works),
        (sample!("recovered-status"), VERIFIED, Expect::Changed),
        (sample!("restored-status"), RESTORED, Expect::Works),
        (sample!("upgraded-status"), UPGRADED, Expect::Works),
        // A proof that is still outstanding doesn't change the state.
        (sample!("proof-pending-status"), RESTORED, Expect::Works),
    ] {
        let ready = Ready::new(Some(id)).await;
        let producer = Producer::start(&ready.harness, None).await;
        producer.set(|served| {
            served
                .raw
                .insert("status", (FrameType::Response, status.to_vec()));
        });
        let reply = ready
            .caller
            .call(
                "route.select",
                &json!({"consumer":fixture::SUMMARY,"requirements":{"iq":0}}),
            )
            .await;
        match expected {
            Expect::Works => assert_eq!(reply.0, FrameType::Response, "{}", reply.1),
            Expect::Withdrawn => assert_withdrawn(&reply, "withdrawn", true),
            Expect::Changed => assert_not_ready(&reply, Some(("catalog_reloading", "wait"))),
            Expect::Pending => assert_not_ready(&reply, Some(("catalog_not_confirmed", "wait"))),
        }
        assert_eq!(producer.count("status"), 1);
    }
}

#[tokio::test]
async fn a_status_whose_record_cannot_be_decoded_is_not_an_older_model_catalog() {
    let mut bad_id: Value = serde_json::from_slice(&verified(VERIFIED, 0)).unwrap();
    bad_id["id"] = json!(VERIFIED.to_uppercase());
    for trust in [bad_id, json!({"state":"verified"}), json!("verified")] {
        let ready = Ready::new(None).await;
        let producer = Producer::start(&ready.harness, None).await;
        let status = json!({"catalog_version":VERSION,"trust":trust});
        producer.set(|served| {
            served.raw.insert(
                "status",
                (FrameType::Response, serde_json::to_vec(&status).unwrap()),
            );
        });
        for (op, reply) in ready.choose("undecodable").await {
            assert_withdrawn(&reply, "unknown", expects_cause(op));
        }
    }
}

#[tokio::test]
async fn an_older_model_catalog_stays_older_until_a_file_appears() {
    let ready = Ready::new(None).await;
    let producer = Producer::start(&ready.harness, None).await;
    producer.set(|served| {
        served
            .raw
            .insert("status", (FrameType::Response, older_status()));
    });
    for (op, (ty, reply)) in ready.choose("older").await {
        assert_eq!(ty, FrameType::Response, "{op}: {reply}");
    }
    assert_eq!(producer.count("status"), 1);
    // It crashes. Routing keeps working and doesn't ask again.
    drop(producer);
    ready.trust.forget();
    let id = "older-crashed";
    let reply = ready
        .runner
        .call("route.account_for", &Ready::admission(id))
        .await;
    assert_eq!(reply.0, FrameType::Response, "{}", reply.1);
    ready.trust.put(Some(sample!("withdrawn-file")));
    for (op, reply) in ready.choose("file-appeared").await {
        assert_withdrawn(&reply, "withdrawn", expects_cause(op));
    }
}

#[tokio::test]
async fn no_file_and_no_answer_is_not_ready() {
    let ready = Ready::new(Some(VERIFIED)).await;
    for (op, reply) in ready.choose("unanswered").await {
        assert_choice_not_ready(op, &reply, "catalog_unchecked");
    }
    let producer = Producer::start(&ready.harness, None).await;
    producer.set(|served| {
        served.raw.insert(
            "status",
            (FrameType::Response, sample!("verified-status").to_vec()),
        );
    });
    ready.trust.forget();
    for (op, (ty, reply)) in ready.choose("answered").await {
        assert_eq!(ty, FrameType::Response, "{op}: {reply}");
    }
}

#[tokio::test]
async fn a_withdrawal_outlasts_its_file_until_something_says_verified() {
    let ready = Ready::new(Some(VERIFIED)).await;
    let producer = Producer::start(&ready.harness, None).await;
    let status = |bytes: Vec<u8>| {
        producer.set(|served| {
            served.raw.insert("status", (FrameType::Response, bytes));
        });
        ready.trust.forget();
    };
    status(older_status());
    ready.trust.put(Some(sample!("withdrawn-file")));
    assert_withdrawn(&ready.choose("seen").await[0].1, "withdrawn", true);
    ready.trust.put(None);
    for (op, reply) in ready.choose("file-gone").await {
        assert_withdrawn(&reply, "withdrawn", expects_cause(op));
    }
    // Neither a pending release nor unreadable content releases it.
    ready.trust.put(Some(sample!("first-release-pending-file")));
    assert_not_ready(
        &ready.choose("pending").await[0].1,
        Some(("catalog_not_confirmed", "wait")),
    );
    ready.trust.put(None);
    assert_withdrawn(&ready.choose("pending-gone").await[0].1, "withdrawn", true);
    status(sample!("verified-status").to_vec());
    for (op, (ty, reply)) in ready.choose("verified").await {
        assert_eq!(ty, FrameType::Response, "{op}: {reply}");
    }
    // Having last seen verified, a missing file asks and accepts an older answer.
    status(older_status());
    for (op, (ty, reply)) in ready.choose("older").await {
        assert_eq!(ty, FrameType::Response, "{op}: {reply}");
    }
}

#[tokio::test]
async fn started_work_can_renew_report_and_release_while_withdrawn() {
    let ready = Ready::new(Some(VERIFIED)).await;
    ready.trust.put(Some(sample!("verified-file")));
    let extra = ready
        .runner
        .call("route.account_for", &Ready::admission("unstarted"))
        .await;
    assert_eq!(extra.0, FrameType::Response, "{}", extra.1);
    ready.trust.put(Some(sample!("withdrawn-file")));
    let mut renewal = Ready::admission("renewal");
    renewal["mode"] = json!("renew");
    renewal["conversation_key"] = json!("conversation");
    renewal["expected_pin"] = json!({"id":ready.admitted["pin"]["id"],
        "generation":ready.admitted["pin"]["generation"]});
    for (op, params) in [
        ("route.account_for", renewal),
        (
            "route.account_observe",
            json!({"event_id":"done","kind":"completed","admission_id":"admission",
            "run_id":"run","served_account_id":ready.admitted["account"]["account_id"],
            "credential_id":ready.admitted["account"]["credential_id"]}),
        ),
        ("route.account_release", json!({"admission_id":"unstarted"})),
    ] {
        let (ty, reply) = ready.runner.call(op, &params).await;
        assert_eq!(ty, FrameType::Response, "{op}: {reply}");
    }
    let (ty, reply) = ready
        .caller
        .call(
            "route.report",
            &json!({"decision_id":ready.continuation["previous_decision_id"],
            "outcome":"completed","usage":{"input_tokens":100,"output_tokens":20}}),
        )
        .await;
    assert_eq!(ty, FrameType::Response, "{reply}");
    assert_withdrawn(&ready.choose("still").await[0].1, "withdrawn", true);
}

#[tokio::test]
async fn health_names_the_state_and_degrades_while_refusing() {
    let ready = Ready::new(Some(VERIFIED)).await;
    for (file, state, refusing) in [
        (sample!("verified-file"), "verified", false),
        (sample!("withdrawn-file"), "withdrawn", true),
        (b"{".as_slice(), "unknown", true),
        (sample!("recovered-file"), "verified", true),
    ] {
        ready.trust.put(Some(file));
        let credentials = ready.harness.credentials();
        let report = serde_json::to_value(
            crate::tests::health_report_for_with_credentials(
                crate::QuotaCache::default(),
                &credentials,
            )
            .await,
        )
        .unwrap();
        assert_eq!(
            report["metrics"]["fusiformCatalog"]["trust"],
            json!({"state":state,"refusing":refusing})
        );
        let detail = report["detail"].as_str().unwrap_or_default();
        assert_eq!(detail.contains("model list"), refusing, "{report}");
        if refusing {
            assert_eq!(report["status"], "degraded", "{report}");
        }
    }
}
