//! Routing's question about a saved reset, between the two real programs.
//!
//! Both sides test their half against recorded samples. Only the real service
//! shows that the question arrives: it says who asks, and insula hears nobody
//! but routing.
//!
//! Insula can't be pointed at a stand-in provider, so no reset is used here.
//! It has no readable Claude account and says that it can't tell.

use std::path::Path;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use serde_json::{json, Value};
use striatum_store::{dev_descriptor, PersistedAccountReading, SqliteRouteStateStore};
use subc_protocol::FrameType;
use tokio::net::TcpStream;

use super::common::{control_rpc, raw_route_request};
use super::*;
use crate::real_programs::routing_health_reached_fixtures;

const CONSUMER: &str = "mason";
/// The account that each of the vault's Claude sign-ins belongs to.
const ACCOUNTS: [(&str, &str); 2] = [
    (
        "oauth:anthropic:first",
        "00000000-0000-4000-8000-000000000001",
    ),
    (
        "oauth:anthropic:second",
        "00000000-0000-4000-8000-000000000002",
    ),
];
/// Only a guard against a hang. Every wait ends as soon as its condition holds.
const PATIENCE: Duration = Duration::from_secs(90);

fn now_ms() -> u64 {
    let since = SystemTime::now().duration_since(UNIX_EPOCH).unwrap();
    u64::try_from(since.as_millis()).unwrap()
}

/// The vault's rows for two people's Claude subscriptions, and no other
/// provider's: nothing else can do the job.
fn claude_sign_ins() -> Vec<Value> {
    ACCOUNTS
        .iter()
        .map(|(credential, account)| {
            json!({
                "id":credential, "account_id":account,
                "categories":["anthropic-native", "llm-provider"],
                "type":"oauth", "auth_method":"oauth", "refresh_adapter":"anthropic",
                "serves":["anthropic"], "provider_ids":["anthropic"],
                "state":"active", "record_version":1, "operations":["read"],
            })
        })
        .collect()
}

fn use_saved_resets(config_dir: &Path, choice: &str) {
    std::fs::write(
        config_dir.join("insula.jsonc"),
        json!({"claude":{"saved_resets":choice}}).to_string(),
    )
    .unwrap();
}

/// Somebody waits for the consumer's work, and routing's last run read every
/// account at its weekly limit with a saved reset left. Routing keeps such a
/// reading for 20 minutes, and insula never replaces it here: without a
/// complete list of accounts it doesn't say that one is gone.
fn used_up_accounts(config_dir: &Path, data_home: &Path) {
    use_saved_resets(config_dir, "by_hand");
    let settings = config_dir.join("striatum.jsonc");
    let mut written: Value =
        serde_json::from_str(&std::fs::read_to_string(&settings).unwrap()).unwrap();
    written["consumer_priorities"] = json!({CONSUMER:"worker"});
    std::fs::write(&settings, written.to_string()).unwrap();

    let database = data_home.join("cortexkit").join(MODULE_ID).join("store.db");
    std::fs::create_dir_all(database.parent().unwrap()).unwrap();
    let time = {
        let conn = rusqlite::Connection::open_in_memory().unwrap();
        move |hours: i64| -> String {
            conn.query_row(
                "SELECT strftime('%Y-%m-%dT%H:%M:%SZ', 'now', ?1)",
                [format!("{hours} hours")],
                |row| row.get(0),
            )
            .unwrap()
        }
    };
    let readings = ACCOUNTS.map(|(credential, account)| PersistedAccountReading {
        provider: "claude".into(),
        account_id: account.into(),
        entry_json: json!({
            "provider":"claude", "apiProvider":"anthropic", "account":account,
            "credentialRef":credential, "source":"vault", "fetchedAt":time(0),
            "savedResets":{"availableCount":1}, "spend":[],
            "usage":{
                "primary":{"usedPercent":10.0, "windowMinutes":300, "resetsAt":time(4)},
                "secondary":{"usedPercent":100.0, "windowMinutes":10_080, "resetsAt":time(30)},
            }
        })
        .to_string(),
        fetched_at: Some(time(0)),
        received_at: i64::try_from(now_ms()).unwrap(),
        tombstoned_at: None,
    });
    // The service gives every module's store this name. Routing refuses a store
    // that was made under another one.
    let mut descriptor = dev_descriptor(MODULE_ID, database.to_str().unwrap());
    descriptor.storage_namespace = "default".into();
    let store = SqliteRouteStateStore::open(&descriptor).unwrap();
    store.put_account_quota_poll(&readings, &[]).unwrap();
}

/// Restart routing, so that it reads insula's settings now instead of at its
/// next full reading. What it knows about the accounts comes from its store.
async fn restart_routing(consumer: &mut TcpStream) -> TestRoute {
    let frame = control_rpc(
        consumer,
        7000,
        json!({"op":"supervisor.restart", "module_id":MODULE_ID}),
    )
    .await;
    let restarted: Value = serde_json::from_slice(&frame.body).unwrap();
    assert_eq!(restarted["applied"], true, "{restarted}");
    routing_ready(consumer).await
}

/// Wait until routing has both stand-ins' lists and an answer from insula.
async fn routing_ready(consumer: &mut TcpStream) -> TestRoute {
    wait_for_catalog(consumer, MODULE_ID, PATIENCE).await;
    let deadline = tokio::time::Instant::now() + PATIENCE;
    loop {
        let frame = control_rpc(
            consumer,
            7001,
            json!({"op":"supervisor.health_probe", "module_id":MODULE_ID}),
        )
        .await;
        let health: Value = serde_json::from_slice(&frame.body).unwrap();
        if routing_health_reached_fixtures(&health) {
            break;
        }
        assert!(tokio::time::Instant::now() < deadline, "{health}");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    let route = open(consumer, MODULE_ID, 7002).await;
    loop {
        let status = route_quota_status(consumer, route, 7003).await;
        let quota = &status["result"];
        // A restarted routing starts with the readings from its store.
        if quota["available"] == true && quota["restoredFromMs"].is_null() {
            return route;
        }
        assert!(tokio::time::Instant::now() < deadline, "{status}");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

async fn open(consumer: &mut TcpStream, module: &str, corr: u64) -> TestRoute {
    let frame = control_rpc(
        consumer,
        corr,
        json!({"op":"route.open",
            "target":{"kind":"management_surface", "module_id":module},
            "identity":{"harness":"striatum-e2e", "session":"session-1"}}),
    )
    .await;
    let reply: Value = serde_json::from_slice(&frame.body).unwrap();
    assert_eq!(frame.header.ty, FrameType::Response, "{reply}");
    TestRoute {
        channel: u16::try_from(reply["route_channel"].as_u64().unwrap()).unwrap(),
        epoch: u32::try_from(reply["route_epoch"].as_u64().unwrap()).unwrap(),
    }
}

/// The selection that no account can serve.
async fn refused_selection(consumer: &mut TcpStream, route: TestRoute, corr: u64) -> Value {
    let work = json!({"consumer":CONSUMER, "requirements":{"iq":50}});
    let (kind, reply) = select_with_runner(consumer, route, corr, work).await;
    eprintln!("[both-modules] route.select -> {reply}");
    assert_eq!(kind, FrameType::Error, "{reply}");
    assert_eq!(reply["code"], "no_route", "{reply}");
    reply
}

fn lines_with<'a>(log: &'a str, text: &str) -> Vec<&'a str> {
    log.lines().filter(|line| line.contains(text)).collect()
}

#[tokio::test]
#[ignore = "builds subc-core + insula in sibling repos and binds loopback ports"]
async fn usage_limits_answers_routings_question_about_a_saved_reset() {
    // On a Mac, insula would also look into the keychain, which the service's
    // throwaway home folder doesn't hide.
    assert!(cfg!(target_os = "linux"), "runs on a Linux build server");
    let daemon = start_both_modules_daemon(Setup {
        // Nothing listens there, so no request leaves this computer.
        quota_env: json!({"ALL_PROXY":"http://127.0.0.1:9", "HTTPS_PROXY":"http://127.0.0.1:9",
            "HTTP_PROXY":"http://127.0.0.1:9", "NO_PROXY":""}),
        listing: claude_sign_ins(),
        prepare: used_up_accounts,
    })
    .await;
    let mut consumer = connect_consumer(&daemon.connection_file).await;
    wait_for_catalog(&mut consumer, QUOTA_MODULE_ID, SETUP_TIMEOUT).await;

    // While a person uses the resets by hand, the request ends.
    let routing = routing_ready(&mut consumer).await;
    let ordinary = refused_selection(&mut consumer, routing, 1).await;
    assert_ne!(ordinary["detail"]["reason"], "concurrency_full");
    assert!(ordinary["detail"].get("waiting_for").is_none());

    // The same request waits once insula may use one by itself.
    use_saved_resets(&daemon.rig.join("config/cortexkit"), "when_work_stops");
    let insula = open(&mut consumer, QUOTA_MODULE_ID, 2).await;
    let deadline = tokio::time::Instant::now() + PATIENCE;
    loop {
        let usage = json!({"method":"usage.get", "params":{}});
        let reply = raw_route_request(&mut consumer, insula, 3, usage).await;
        if reply["savedResetUse"]["claude"] == "when_work_stops" {
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "insula never took over the setting: {}",
            reply["savedResetUse"]
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    let routing = restart_routing(&mut consumer).await;
    let sent = now_ms();
    let waiting = refused_selection(&mut consumer, routing, 4).await;
    let received = now_ms();
    assert_eq!(waiting["detail"]["reason"], "concurrency_full");
    assert_eq!(waiting["detail"]["waiting_for"], "saved_reset");
    // The contract: come back five seconds after routing looked.
    let again = waiting["detail"]["reset_at_ms"].as_u64().unwrap();
    assert!(
        (sent + 5_000..=received + 5_000).contains(&again),
        "{again} isn't five seconds after a time between {sent} and {received}"
    );

    const ANSWER: &str = "Usage Limits about a saved reset of claude: ";
    let deadline = tokio::time::Instant::now() + PATIENCE;
    let log = loop {
        let log = daemon.log_of(MODULE_ID).unwrap();
        if log.contains(ANSWER) {
            break log;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "routing logged no answer:\n{log}"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    };
    daemon.print_log_of(QUOTA_MODULE_ID);
    daemon.print_log_of(MODULE_ID);
    // One question in the whole log: the request before the change sent none.
    let asked = lines_with(&log, "asking Usage Limits to use a saved reset");
    assert_eq!(asked.len(), 1, "{asked:?}");
    assert!(asked[0].contains("limit of claude;"), "{asked:?}");
    // Insula checks who asks before it looks at any account. These reasons are
    // about accounts, so it let routing in. Which one comes depends on what it
    // makes of a vault whose sign-ins it can't read. A question that it turned
    // away, or didn't know, would show here as "failed".
    let answers = lines_with(&log, ANSWER);
    assert_eq!(answers.len(), 1, "{answers:?}");
    assert!(
        ["reading_unknown", "no_fitting_reset", "account_has_room"]
            .iter()
            .any(|reason| answers[0].contains(&format!("{ANSWER}not used ({reason})"))),
        "{answers:?}"
    );
}
