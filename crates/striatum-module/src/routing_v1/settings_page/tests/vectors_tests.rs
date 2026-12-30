//! Record the actual frames consumed by the desktop settings page.

use super::super::super::conformance_tests::{
    note_settings, with_recorded_digests, without_recorded_defaults,
};
use super::decision_task_tests::{
    classify, decision_computer, old_decision, CLASSIFY, MAIL, QUICK,
};
use super::draft_effects_tests::*;
use super::paid_choice_tests::{
    answer, computer, declare_tasks, job, save, ATLAS, NOVA, PAID_ONE, PAID_TWO,
};
use super::plan_quota_tests::{simulated_job, use_up_the_week, ONLY_PLAN, RESET};
use super::*;
use sha2::{Digest, Sha256};
use std::path::Path;

const FIRST_SET: &str = "route-settings-page-v1";

fn hold_sample(path: &Path, generation: u64, text: &str, fleet: Option<&Value>) {
    // The harness noted the settings files it wrote; others are plain JSON.
    let config: Value = serde_json::from_str(text).unwrap();
    if config.to_string() == text {
        note_settings(&config, Value::to_string);
    }
    crate::settings_page::hold(path, MODULE, &view(generation, Some(text), fleet));
}

/// The samples as an app of the first version reads them: without what the page
/// says since, and with the digests of the published settings.
fn as_published(mut samples: BTreeMap<String, Value>) -> String {
    for sample in samples.values_mut() {
        if let Some(page) = sample
            .pointer_mut("/reply/result")
            .and_then(Value::as_object_mut)
        {
            page.remove("paid_keys");
        }
    }
    with_recorded_digests(serde_json::to_string_pretty(&samples).unwrap() + "\n")
}

async fn sample(
    cases: &mut BTreeMap<String, Value>,
    name: &str,
    route: &Route,
    method: &str,
    params: Value,
    error: Option<&str>,
) -> Value {
    let (frame, mut reply) = route.call(method, &params).await;
    if let Some(code) = error {
        assert_eq!(frame, FrameType::Error, "{name}: {reply}");
        assert_eq!(reply["code"], code, "{name}: {reply}");
    } else {
        assert_eq!(frame, FrameType::Response, "{name}: {reply}");
    }
    assert!(
        serde_json::to_string_pretty(&reply).unwrap().len() < 60_000,
        "{name} outgrew the sample fixture"
    );
    if method == OP && error.is_none() {
        // Without this flag, apps explain that Fixed order picks an account
        // again on every turn. No saved preference changed between recordings.
        let check_order = |file: &str, body: &Value| {
            if name == "as-saved" {
                let path = Path::new(env!("CARGO_MANIFEST_DIR"))
                    .join("../../test-vectors/route-ordered-account-v1")
                    .join(file);
                let expected: Value =
                    serde_json::from_slice(&std::fs::read(path).unwrap()).unwrap();
                assert_eq!(body, &expected, "{file}");
            }
        };
        check_order("ordered-after.json", &reply);
        assert_eq!(
            reply["result"]
                .as_object_mut()
                .unwrap()
                .remove("ordered_keeps_account"),
            Some(json!(true)),
            "{name}"
        );
        check_order("ordered-before.json", &reply);
    }
    cases.insert(
        name.to_owned(),
        json!({
            "request": {"method": method, "params": params}, "reply": reply
        }),
    );
    reply["result"].clone()
}

/// A small computer whose only login is a key with a price per use, and later a
/// second one.
async fn paid_choice_samples() -> BTreeMap<String, Value> {
    let mut cases = BTreeMap::new();
    let hold_at = |harness: &Harness, generation| {
        let path = harness.config_path_for_test();
        let text = std::fs::read_to_string(&path).unwrap();
        hold_sample(&path, generation, &text, None);
    };
    let (harness, person, module) = computer(&[PAID_ONE], &[]).await;
    hold_at(&harness, 21);
    let open = sample(&mut cases, "open", &person, OP, json!({}), None).await;
    assert_eq!(open["paid_choice"]["jobs_refused"], true);
    sample(
        &mut cases,
        "refused-job",
        &module,
        "route.select",
        job(MASON),
        Some("no_route"),
    )
    .await;
    let reply = &mut cases.get_mut("refused-job").unwrap()["reply"];
    *reply = crate::causes::common::tests::paired(
        "refused-job",
        reply.take(),
        json!([{"code":"paid_use_not_allowed","group":"permission","values":{"provider":{"id":NOVA}}}]),
        false,
    );
    for (name, on) in [("after-yes", true), ("after-no", false)] {
        let click = click(&open, answer(NOVA, on));
        let answered = sample(&mut cases, name, &person, OP, click, None).await;
        assert!(answered.get("paid_choice").is_none(), "{name}");
    }

    let (harness, person, _) = computer(&[PAID_ONE, PAID_TWO], &[]).await;
    hold_at(&harness, 22);
    let page = super::call(&person, json!({})).await;
    let yes = super::call(&person, click(&page, answer(NOVA, true))).await;
    save(&harness, &yes);
    hold_at(&harness, 23);
    let second = "second-key-after-a-saved-yes";
    let second = sample(&mut cases, second, &person, OP, json!({}), None).await;
    assert_eq!(second["paid_choice"]["plans"][0]["id"], ATLAS);
    assert_eq!(second["paid_choice"]["jobs_refused"], false);
    cases
}

/// A computer whose only plan has used up its week.
async fn used_up_week_samples() -> BTreeMap<String, Value> {
    let mut cases = BTreeMap::new();
    let (harness, person, _) = computer(&[ONLY_PLAN], &[]).await;
    use_up_the_week(&harness, ONLY_PLAN.provider);
    let path = harness.config_path_for_test();
    let text = std::fs::read_to_string(&path).unwrap();
    hold_sample(&path, 24, &text, None);
    let page = super::call(&person, json!({})).await;
    let refused = sample(
        &mut cases,
        "out-of-quota-until-reset",
        &person,
        "route.settings_simulate",
        simulated_job(&page),
        None,
    )
    .await;
    assert_eq!(refused["refused"]["resets_at_ms"], RESET);
    cases
}

/// A computer that states no setting, with a plan, a key with a price per use
/// and a provider whose model needs no login.
async fn built_in_samples() -> BTreeMap<String, Value> {
    const FREE: &str = "example-free/nimbus";
    let mut cases = BTreeMap::new();
    let (provider, model) = FREE.split_once('/').unwrap();
    let (harness, person, _) = computer(&[ONLY_PLAN, PAID_ONE], &[(provider, model)]).await;
    harness.edit_config(without_recorded_defaults);
    let path = harness.config_path_for_test();
    let text = std::fs::read_to_string(&path).unwrap();
    hold_sample(&path, 25, &text, None);
    let page = sample(&mut cases, "built-in", &person, OP, json!({}), None).await;
    assert_eq!(page["paid_keys"]["source"], json!({"from": "built_in"}));
    let free = cell(&page, FREE, MASON);
    assert_eq!(free["state"], "named");
    assert_eq!(free["source"], json!({"from": "built_in"}));
    let by_price = json!({"kind": "paid_keys", "value": "by_price"});
    let changed = click(&page, by_price);
    let changed = sample(&mut cases, "paid-keys-by-price", &person, OP, changed, None).await;
    assert_eq!(changed["paid_keys"]["value"], "by_price");
    let allow = json!({"kind": "rule", "task": MASON, "target": FREE, "state": "automatic"});
    let allow = click(&page, allow);
    let allowed = sample(&mut cases, "free-model-automatic", &person, OP, allow, None).await;
    assert_eq!(cell(&allowed, FREE, MASON)["state"], "automatic");
    cases
}

/// A computer with one account of a plan in each state.
async fn account_state_samples() -> BTreeMap<String, Value> {
    let mut cases = BTreeMap::new();
    let harness = super::account_states_tests::computer();
    let path = harness.config_path_for_test();
    let text = std::fs::read_to_string(&path).unwrap();
    hold_sample(&path, 26, &text, None);
    let person = direct(&harness).await;
    let name = "account-in-each-state";
    sample(&mut cases, name, &person, OP, json!({}), None).await;
    cases
}

/// A new computer before anybody has written a setting: first without any
/// login, then with one key that has a price per use, and one whose model list
/// hasn't arrived yet.
async fn new_computer_samples() -> BTreeMap<String, Value> {
    let mut cases = BTreeMap::new();
    let without_logins = |harness: &Harness| {
        let empty = cortexkit_claustrum_client::ScopedCredentialListing {
            view: "example-empty-vault".into(),
            ..Default::default()
        };
        let credentials = harness.credentials();
        credentials.lock().unwrap().apply_listing(&empty, NOW);
    };
    let unwritten = |harness: &Harness, generation| {
        let path = harness.config_path_for_test();
        crate::settings_page::hold(&path, MODULE, &view(generation, None, None));
    };

    let (harness, person, _) = computer(&[PAID_ONE], &[]).await;
    unwritten(&harness, 27);
    let name = "one-paid-key";
    let page = sample(&mut cases, name, &person, OP, json!({}), None).await;
    assert_eq!(page["paid_choice"]["plans"][0]["id"], NOVA);
    without_logins(&harness);
    unwritten(&harness, 28);
    let page = sample(&mut cases, "no-login", &person, OP, json!({}), None).await;
    assert!(page.get("paid_choice").is_none());

    let harness = Harness::new("settings-sample-new-computer");
    // The harness names tasks of its own in the settings it writes.
    harness.edit_config(|config| config["consumers"] = json!({}));
    declare_tasks();
    without_logins(&harness);
    unwritten(&harness, 29);
    let person = direct(&harness).await;
    let name = "no-model-list-yet";
    let page = sample(&mut cases, name, &person, OP, json!({}), None).await;
    assert_eq!(page["catalog"]["state"], "not_loaded");
    cases
}

/// A computer whose module for classification asked for jobs of three
/// difficulties. One more is from before their difficulty was recorded.
async fn classification_samples() -> [(&'static str, BTreeMap<String, Value>); 2] {
    let (mut pages, mut simulations) = (BTreeMap::new(), BTreeMap::new());
    let (harness, person, module) = decision_computer().await;
    let path = harness.config_path_for_test();
    let text = std::fs::read_to_string(&path).unwrap();
    hold_sample(&path, 30, &text, None);
    old_decision(&harness, "old", MAIL);
    for (iq, questions) in [(10, 1), (10, 4), (55, 2), (90, 1)] {
        let requirements = json!({"iq": iq, "eq": 20, "questions": questions});
        classify(&harness, &module, MAIL, requirements).await;
    }
    let name = "classification-jobs";
    let page = sample(&mut pages, name, &person, OP, json!({}), None).await;
    assert_eq!(task(&page, MAIL)["jobs"]["total"], 4);
    assert_eq!(task(&page, MAIL)["demand"].as_array().unwrap().len(), 3);
    assert_eq!(task(&page, CLASSIFY)["mix"], json!([]));

    let simulate = "route.settings_simulate";
    let job = |iq| json!({"base": page["base"], "edits": [], "task": MAIL, "iq": iq, "eq": 20});
    let name = "classification-job";
    sample(&mut simulations, name, &person, simulate, job(55), None).await;
    let mut without = job(10);
    without["out_of_quota"] = json!([QUICK.split_once('/').unwrap().0]);
    let name = "classification-without-one-plan";
    sample(&mut simulations, name, &person, simulate, without, None).await;
    [("page.json", pages), ("simulate.json", simulations)]
}

/// A computer whose only plan was never read by Usage Limits, when quick setup
/// should keep a share of it free.
async fn unread_plan_samples() -> BTreeMap<String, Value> {
    let mut cases = BTreeMap::new();
    let (harness, person, _) = computer(&[ONLY_PLAN], &[]).await;
    crate::ACCOUNT_QUOTA.get().unwrap().lock().unwrap().readings = Default::default();
    let path = harness.config_path_for_test();
    let text = std::fs::read_to_string(&path).unwrap();
    hold_sample(&path, 31, &text, None);
    let page = super::call(&person, json!({})).await;
    let asked = click(&page, json!({"kind": "quick_setup", "keep_free": 20}));
    let name = "keep-free-without-reading";
    let left_out = sample(&mut cases, name, &person, OP, asked, None).await;
    assert_eq!(left_out["edits"], json!([]));
    assert_eq!(
        left_out["changes"]["warnings"],
        json!([{"code": "keep_free_left_out", "plan": ONLY_PLAN.provider,
            "reason": "no_quota_reading"}])
    );
    settings(&harness, |config| {
        config["providers"][ONLY_PLAN.provider]["service_tier"] = json!("fast");
    });
    let text = std::fs::read_to_string(&path).unwrap();
    hold_sample(&path, 32, &text, None);
    let name = "speed-of-a-plan";
    let page = sample(&mut cases, name, &person, OP, json!({}), None).await;
    let speed = &task(&page, MASON)["speed"];
    assert_eq!(speed["value"], "standard");
    assert_eq!(
        speed["exceptions"],
        json!([{"target": {"plan": ONLY_PLAN.provider}, "value": "fast"}])
    );
    cases
}

/// What the settings schema says about `paid_keys`.
fn paid_keys_schema() -> BTreeMap<String, Value> {
    let schema: Value =
        serde_json::from_str(include_str!("../../../../routing-config.schema.json")).unwrap();
    let entry = schema.pointer("/properties/paid_keys").unwrap();
    BTreeMap::from([("/properties/paid_keys".into(), entry.clone())])
}

/// The same with the description that a published set was recorded with.
fn paid_keys_schema_described(as_published: &str) -> BTreeMap<String, Value> {
    let mut schema = paid_keys_schema();
    let entry = schema.get_mut("/properties/paid_keys").unwrap();
    entry["description"] = json!(as_published);
    schema
}

const PAID_KEYS_IN_SET_TWO: &str = "Whether routing uses a pay-per-use key by itself only when no plan can do the job (`after_plans`), or whenever it is cheaper (`by_price`).";
const PAID_KEYS_IN_SET_SIX: &str = "Whether routing uses a pay-per-use key by itself only when no plan can do the job (`after_plans`), or whenever it is cheaper (`by_price`). A plan that pauses for a moment is waited for, and a plan's larger model comes before a pay-per-use key.";

#[test]
fn personal_models_schema_matches_its_published_shape() {
    let schema = crate::managed_settings::emitted_schema();
    let excerpt = [
        "/properties/personal_models",
        "/$defs/PersonalModelProfile",
        "/$defs/PersonalModelHarness",
        "/$defs/PersonalModelProject",
        "/$defs/PersonalModelChoice",
        "/$defs/PersonalProjectModelChoice",
        "/$defs/PersonalNamedModel",
        "/$defs/PersonalChatModel",
    ]
    .into_iter()
    .map(|path| (path.to_owned(), schema.pointer(path).unwrap().clone()))
    .collect();
    record_set(
        "route-settings-page-v1.8",
        [("config-schema.json", excerpt)],
    );
}

#[tokio::test]
async fn settings_page_frames_match_the_desktop_samples() {
    let _clock = crate::InjectedClock::set(NOW);
    let mut pages = BTreeMap::new();
    let mut errors = BTreeMap::new();
    let mut simulations = BTreeMap::new();
    const SIM: &str = "route.settings_simulate";

    let (harness, route) = example(false, false).await;
    // Keep the sample generation independent of other harnesses in this test.
    let path = harness.config_path_for_test();
    let text = std::fs::read_to_string(&path).unwrap();
    hold_sample(&path, 17, &text, None);
    let saved = sample(&mut pages, "as-saved", &route, OP, json!({}), None).await;
    assert_eq!(
        find(&saved["plans"], COVERED)["paid_automatic"],
        Value::Null
    );
    assert_eq!(task(&saved, ORDER)["choice"]["value"], "order");
    assert_eq!(task(&saved, "prefrontal.mason.review")["jobs"]["total"], 0);
    assert!(task(&saved, PANEL)["panels"].is_array());

    let no_jobs = sample(
        &mut pages,
        "no-jobs",
        &route,
        OP,
        click(
            &saved,
            json!({
                "kind":"rule", "task":"prefrontal.mason.review", "target":SOL, "state":"never"
            }),
        ),
        None,
    )
    .await;
    assert_eq!(task(&no_jobs, "prefrontal.mason.review")["mix"], json!([]));
    let rule = sample(
        &mut pages,
        "rule-change",
        &route,
        OP,
        click(
            &saved,
            json!({
                "kind":"rule", "task":"head", "target":SOL, "state":"never"
            }),
        ),
        None,
    )
    .await;
    assert_eq!(rule["changes"]["chat"]["removed"], json!([SOL]));
    let one = sample(
        &mut pages,
        "one-account-left",
        &route,
        OP,
        click(&saved, block(COMPASS)),
        None,
    )
    .await;
    assert!(
        notice(&one, "one_account_left").is_some_and(|warning| warning["suggestion"].is_object()),
        "{}",
        one["notices"]
    );
    let covered_off = super::call(
        &route,
        click(
            &saved,
            json!({
                "kind": "rule", "task": MASON, "target": {"plan": COVERED}, "state": "never"
            }),
        ),
    )
    .await;
    let nothing = sample(
        &mut pages,
        "no-model-left",
        &route,
        OP,
        click(&covered_off, block(SOL)),
        None,
    )
    .await;
    assert!(notice(&nothing, "no_model_left").is_some());
    let quick = sample(
        &mut pages,
        "quick-setup",
        &route,
        OP,
        click(
            &saved,
            json!({
                "kind":"quick_setup", "plans": {OPENAI: false}, "level": "balanced"
            }),
        ),
        None,
    )
    .await;
    assert!(
        quick["changes"]["warnings"]
            .as_array()
            .unwrap()
            .iter()
            .any(|w| w["code"] == "order_changed"),
        "{}",
        quick["changes"]
    );
    let paid = sample(
        &mut pages,
        "uses-paid-key",
        &route,
        OP,
        click(
            &saved,
            json!({
                "kind":"paid_automatic", "plan":METERED, "on": true
            }),
        ),
        None,
    )
    .await;
    assert!(
        paid["changes"]["warnings"]
            .as_array()
            .unwrap()
            .iter()
            .any(|w| w["code"] == "uses_paid_key"),
        "{}",
        paid["changes"]
    );

    let params = |page: &Value, task, iq, eq| json!({"base": page["base"], "edits": page["edits"], "task": task, "iq": iq, "eq": eq});
    let normal = sample(
        &mut simulations,
        "normal",
        &route,
        SIM,
        params(&saved, MASON, 45, 20),
        None,
    )
    .await;
    let plan = normal["pick"]["plan"].as_str().expect("normal pick");
    let mut without = params(&saved, MASON, 45, 20);
    without["out_of_quota"] = json!([plan]);
    let other = sample(
        &mut simulations,
        "without-one-plan",
        &route,
        SIM,
        without,
        None,
    )
    .await;
    assert_ne!(other["pick"]["plan"], normal["pick"]["plan"]);
    let mut without = params(&saved, MASON, 100, 20);
    without["out_of_quota"] = json!([OPENAI, COVERED]);
    let no_pick = sample(&mut simulations, "no-pick", &route, SIM, without, None).await;
    assert!(no_pick["pick"].is_null());
    sample(
        &mut simulations,
        "order",
        &route,
        SIM,
        params(&saved, ORDER, 60, 20),
        None,
    )
    .await;
    let mut panel = params(&saved, PANEL, 60, 20);
    panel["class"] = json!("audit");
    sample(&mut simulations, "panel", &route, SIM, panel, None).await;

    for (name, request) in [
        (
            "settings_changed",
            json!({"base": {"generation": 16, "digest": saved["base"]["digest"]}, "edits": []}),
        ),
        ("invalid_change", click(&saved, block("example-ai/unknown"))),
        (
            "invalid_edits",
            json!({"base": saved["base"], "edits": [{"module_id": "other", "layer": "user", "path": "/quality_at_100", "set": 1700}]}),
        ),
    ] {
        sample(&mut errors, name, &route, OP, request, Some(name)).await;
    }

    exhaust(&harness, OPENAI, NOW as i64);
    exhaust(&harness, COVERED, NOW as i64);
    exhaust(&harness, METERED, NOW as i64);
    let quota = sample(&mut pages, "out-of-quota", &route, OP, json!({}), None).await;
    assert_eq!(
        notice(&quota, "no_model_left").unwrap()["reason"],
        "out_of_quota"
    );
    harness
        .credentials()
        .lock()
        .unwrap()
        .catalog_trust
        .restore(true);
    let withdrawn = sample(&mut pages, "withdrawn", &route, OP, json!({}), None).await;
    assert_eq!(withdrawn["catalog"]["state"], "withdrawn");
    let withdrawn_draft = sample(
        &mut pages,
        "withdrawn-draft",
        &route,
        OP,
        click(&withdrawn, block(SOL)),
        None,
    )
    .await;
    assert_eq!(withdrawn_draft["changes"]["complete"], false);
    sample(
        &mut simulations,
        "withdrawn",
        &route,
        SIM,
        params(&withdrawn, MASON, 60, 20),
        None,
    )
    .await;

    let (locked, _) = example(false, false).await;
    locked.edit_config(|config| config["providers"][OPENAI]["keep_free_percent"] = json!(25));
    let path = locked.config_path_for_test();
    let mut user: Value = serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap();
    let providers = user.as_object_mut().unwrap().remove("providers").unwrap();
    let fleet = json!({"providers": providers});
    hold_sample(&path, 18, &user.to_string(), Some(&fleet));
    let route = direct(&locked).await;
    let locked = sample(&mut pages, "locked", &route, OP, json!({}), None).await;
    assert_eq!(
        find(&locked["plans"], OPENAI)["keep_free_percent"]["locked"],
        "set_for_all_computers"
    );
    let cold = Harness::new("settings-sample-not-ready");
    sample(
        &mut errors,
        "routing_not_ready",
        &direct(&cold).await,
        OP,
        json!({}),
        Some("routing_not_ready"),
    )
    .await;

    record_set(
        FIRST_SET,
        [
            ("page.json", pages),
            ("paid-choice.json", paid_choice_samples().await),
            ("refusals.json", errors),
            ("simulate.json", simulations),
        ],
    );
    record_set(
        "route-settings-page-v1.2",
        [
            (
                "config-schema.json",
                paid_keys_schema_described(PAID_KEYS_IN_SET_TWO),
            ),
            ("page.json", built_in_samples().await),
            ("simulate.json", used_up_week_samples().await),
        ],
    );
    record_set(
        "route-settings-page-v1.3",
        [("page.json", account_state_samples().await)],
    );
    record_set(
        "route-settings-page-v1.4",
        [("page.json", new_computer_samples().await)],
    );
    // Set 1.5 stays as published, but nothing compares it any more: in it,
    // classification uses a paid model that nobody has allowed.
    let [(page, mut pages), simulations] = classification_samples().await;
    pages.extend(unread_plan_samples().await);
    record_set(
        "route-settings-page-v1.6",
        [
            (
                "config-schema.json",
                paid_keys_schema_described(PAID_KEYS_IN_SET_SIX),
            ),
            (page, pages),
            simulations,
        ],
    );
    record_set(
        "route-settings-page-v1.7",
        [("config-schema.json", paid_keys_schema())],
    );
}

fn record_set<const N: usize>(set: &str, files: [(&str, BTreeMap<String, Value>); N]) {
    let directory = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../test-vectors")
        .join(set);
    let update = std::env::var_os("UPDATE_ROUTE_SETTINGS_PAGE_VECTORS").is_some();
    let readme = std::fs::read(directory.join("README.md")).unwrap();
    let mut sums = format!("{:x}  README.md\n", Sha256::digest(readme));
    for (name, samples) in files {
        let bytes = if set == FIRST_SET {
            as_published(samples)
        } else {
            serde_json::to_string_pretty(&samples).unwrap() + "\n"
        };
        record(&directory.join(name), &bytes, update);
        sums.push_str(&format!("{:x}  {name}\n", Sha256::digest(bytes)));
    }
    record(&directory.join("SHA256SUMS"), &sums, update);
}

fn record(path: &Path, expected: &str, update: bool) {
    let recorded = std::fs::read_to_string(path).unwrap_or_default();
    if recorded == expected {
        return;
    }
    // A published sample stays as it is, so an update never rewrites the first set.
    if update && !path.parent().unwrap().ends_with(FIRST_SET) {
        std::fs::write(path, expected).unwrap();
        return;
    }
    let line = recorded
        .lines()
        .zip(expected.lines())
        .position(|(recorded, now)| recorded != now)
        .unwrap_or_default();
    let around = |text: &str| -> Vec<String> {
        text.lines()
            .skip(line.saturating_sub(3))
            .take(8)
            .map(str::to_owned)
            .collect()
    };
    panic!(
        "{} changed at line {}; see the fixture README\nrecorded: {:#?}\nnow: {:#?}",
        path.display(),
        line + 1,
        around(&recorded),
        around(expected)
    );
}
