//! `route.account_choices` through the real frame handler and a real store:
//! which accounts are listed under which provider, how seats sharing one
//! account id are grouped, who may ask, and the recorded sample replies.

use std::sync::Arc;

use cortexkit_claustrum_client::{
    ListedCredential, ListedCredentialCondition, ScopedCredentialListing,
};
use serde_json::{json, Value};
use subc_protocol::FrameType;

use super::conformance_tests::{reserved, Harness, Route};
use crate::broca_credentials::BrocaCredentials;

const OP: &str = "route.account_choices";
const SAMPLES_ENV: &str = "UPDATE_ROUTE_ACCOUNT_CHOICES_VECTORS";

fn login(id: &str, provider: &str, method: &str) -> ListedCredential {
    ListedCredential {
        id: id.into(),
        state: "active".into(),
        categories: vec![if method == "gateway" {
            "llm-gateway"
        } else {
            "llm-provider"
        }
        .into()],
        provider_ids: vec![provider.into()],
        serves: vec![provider.into()],
        credential_type: match method {
            // A company gateway login is a key the vault lists under the
            // `gateway` auth method, as in the gateway routing fixtures.
            "apikey" | "gateway" => "apikey",
            _ => "oauth",
        }
        .into(),
        auth_method: Some(method.into()),
        ..Default::default()
    }
}

/// A synthetic vault: two providers, two seats sharing one workspace
/// account, a key the vault lists without an account id, a sign-in that
/// needs re-authorization, a company gateway, and three rows routing never
/// ranks (revoked, media-only, mapped to no provider).
fn listing() -> Vec<ListedCredential> {
    vec![
        ListedCredential {
            account_id: Some("acct-anthropic-a".into()),
            email: Some("person-a@example.com".into()),
            org_name: Some("Example Org".into()),
            plan_tier: Some("max_20x".into()),
            ..login("oauth:anthropic:example-a", "anthropic", "oauth")
        },
        ListedCredential {
            account_id: Some("acct-anthropic-b".into()),
            email: Some("person-b@example.com".into()),
            plan_tier: Some("pro".into()),
            condition: Some(ListedCredentialCondition {
                reason: "needs_reauth".into(),
                since_ms: 1_700_000_000_000,
            }),
            ..login("oauth:anthropic:example-b", "anthropic", "oauth")
        },
        // The vault documents plan tiers as normally absent for keys; these
        // rows fill every field a listed row can carry, so the samples pin
        // that each one reaches the reply whatever the login kind.
        ListedCredential {
            email: Some("key-owner@example.com".into()),
            org_name: Some("Example Org".into()),
            plan_tier: Some("api_tier_2".into()),
            ..login("apikey:anthropic:example", "anthropic", "apikey")
        },
        // Listed out of credential order on purpose: the reply sorts seats.
        ListedCredential {
            account_id: Some("acct-openai-workspace".into()),
            email: Some("seat-two@example.com".into()),
            org_name: Some("Example Workspace".into()),
            plan_tier: Some("business".into()),
            ..login("oauth:openai:seat-2", "openai", "oauth")
        },
        ListedCredential {
            account_id: Some("acct-openai-workspace".into()),
            email: Some("seat-one@example.com".into()),
            org_name: Some("Example Workspace".into()),
            plan_tier: Some("business".into()),
            ..login("oauth:openai:seat-1", "openai", "oauth")
        },
        ListedCredential {
            email: Some("gateway-admin@example.com".into()),
            org_name: Some("Example Company".into()),
            plan_tier: Some("enterprise".into()),
            ..login(
                "gateway:anthropic-gw-example",
                "anthropic-gw-example",
                "gateway",
            )
        },
        ListedCredential {
            state: "revoked".into(),
            account_id: Some("acct-openai-revoked".into()),
            ..login("oauth:openai:revoked", "openai", "oauth")
        },
        ListedCredential {
            categories: vec!["media-provider".into()],
            ..login("apikey:openai:media-only", "openai", "apikey")
        },
        ListedCredential {
            provider_ids: Vec::new(),
            serves: Vec::new(),
            ..login("apikey:unmapped:example", "unmapped", "apikey")
        },
    ]
}

fn listed_credentials() -> BrocaCredentials {
    let mut credentials = BrocaCredentials::default();
    credentials.apply_listing(
        &ScopedCredentialListing {
            view: "account-choices".into(),
            credentials: listing(),
            ..Default::default()
        },
        crate::now_ms(),
    );
    credentials
}

fn fixture() -> Arc<Harness> {
    let harness = Harness::new("account-choices");
    harness.set_credentials(listed_credentials());
    harness
}

/// A route the person at this computer opens: direct and not an agent's.
async fn operator(harness: &Arc<Harness>) -> Route {
    harness.bind(json!({"kind":"direct"}), None).await
}

/// Connected Devices' recorded bind for a paired app, retargeted at routing.
async fn paired_app(harness: &Arc<Harness>) -> (Route, u16, u32) {
    let vectors: Value = serde_json::from_str(include_str!(
        "../../fixtures/callosum-provider-route-binds-v1.1/cases.json"
    ))
    .unwrap();
    let case = vectors["cases"]
        .as_array()
        .unwrap()
        .iter()
        .find(|case| case["case"] == "app")
        .expect("recorded app bind");
    let [bind] = case["binds"].as_array().unwrap().as_slice() else {
        panic!("expected one recorded app bind");
    };
    let mut bind = bind.clone();
    bind["target"] = json!({"kind":"management_surface","module_id":crate::DEFAULT_MODULE_ID});
    let channel = bind["route_channel"].as_u64().unwrap().try_into().unwrap();
    let epoch = bind["epoch"].as_u64().unwrap().try_into().unwrap();
    (
        harness.bind_frame(bind, channel, epoch).await,
        channel,
        epoch,
    )
}

fn every_provider() -> Value {
    json!({"providers":[
        {"provider":"anthropic","accounts":[
            {"account_id":"acct-anthropic-a","kind":"sign_in","sign_ins":[
                {"email":"person-a@example.com","org_name":"Example Org","plan":"max_20x"}
            ]},
            {"account_id":"acct-anthropic-b","kind":"sign_in","sign_ins":[
                {"email":"person-b@example.com","plan":"pro","condition":"needs_reauth"}
            ]},
            {"account_id":"apikey:anthropic:example","kind":"api_key","sign_ins":[
                {"email":"key-owner@example.com","org_name":"Example Org","plan":"api_tier_2"}
            ]}
        ]},
        {"provider":"anthropic-gw-example","accounts":[
            {"account_id":"gateway:anthropic-gw-example","kind":"gateway","sign_ins":[
                {"email":"gateway-admin@example.com","org_name":"Example Company","plan":"enterprise"}
            ]}
        ]},
        {"provider":"openai","accounts":[
            {"account_id":"acct-openai-workspace","kind":"sign_in","sign_ins":[
                {"email":"seat-one@example.com","org_name":"Example Workspace","plan":"business"},
                {"email":"seat-two@example.com","org_name":"Example Workspace","plan":"business"}
            ]}
        ]}
    ]})
}

#[tokio::test]
async fn lists_every_ranked_account_per_provider_by_its_order_id() {
    let harness = fixture();
    let route = operator(&harness).await;
    let (ty, reply) = route.call(OP, &json!({})).await;
    assert_eq!(ty, FrameType::Response, "{reply}");
    assert_eq!(reply["result"], every_provider());
}

#[tokio::test]
async fn account_ids_are_the_ids_account_selection_ranks() {
    // Each listed id must be the one routing's own credential-to-account join
    // gives, so a saved `accounts.order` entry names exactly this account.
    let harness = fixture();
    let credentials = harness.credentials();
    let joined = credentials
        .lock()
        .unwrap()
        .quota_account_ids(&Default::default());
    let route = operator(&harness).await;
    let (_, reply) = route.call(OP, &json!({})).await;
    for (credential, account) in [
        ("oauth:anthropic:example-a", "acct-anthropic-a"),
        ("apikey:anthropic:example", "apikey:anthropic:example"),
        ("oauth:openai:seat-1", "acct-openai-workspace"),
        ("oauth:openai:seat-2", "acct-openai-workspace"),
    ] {
        assert_eq!(
            crate::credential_fences::credential_account_id(&joined, credential).as_deref(),
            Some(account)
        );
        let listed = reply["result"]["providers"]
            .as_array()
            .unwrap()
            .iter()
            .flat_map(|provider| provider["accounts"].as_array().unwrap())
            .any(|entry| entry["account_id"] == account);
        assert!(listed, "{account}: {reply}");
    }
}

#[tokio::test]
async fn reply_carries_no_credential_ids_or_secrets() {
    let harness = fixture();
    let route = operator(&harness).await;
    let (_, reply) = route.call(OP, &json!({})).await;
    for provider in reply["result"]["providers"].as_array().unwrap() {
        for account in provider["accounts"].as_array().unwrap() {
            for sign_in in account["sign_ins"].as_array().unwrap() {
                for key in sign_in.as_object().unwrap().keys() {
                    assert!(
                        ["email", "org_name", "label", "plan", "condition"].contains(&key.as_str()),
                        "{key} in {sign_in}"
                    );
                }
            }
        }
    }
    let text = reply.to_string();
    for absent in ["revoked", "media-only", "unmapped", "oauth:openai:seat-1"] {
        assert!(!text.contains(absent), "{absent} in {text}");
    }
}

#[tokio::test]
async fn provider_narrows_the_reply_and_an_unknown_provider_lists_nothing() {
    let harness = fixture();
    let route = operator(&harness).await;
    let (ty, reply) = route.call(OP, &json!({"provider":"openai"})).await;
    assert_eq!(ty, FrameType::Response, "{reply}");
    assert_eq!(
        reply["result"]["providers"],
        json!([every_provider()["providers"][2]])
    );
    let (ty, reply) = route.call(OP, &json!({"provider":"example-missing"})).await;
    assert_eq!(ty, FrameType::Response, "{reply}");
    assert_eq!(reply["result"], json!({"providers":[]}));
}

#[tokio::test]
async fn unknown_members_and_malformed_params_are_invalid_requests() {
    let harness = fixture();
    let route = operator(&harness).await;
    for params in [
        json!({"provider":"openai","order":true}),
        json!({"providers":"openai"}),
        json!({"provider":7}),
        json!(null),
    ] {
        let (ty, reply) = route.call(OP, &params).await;
        assert_eq!(ty, FrameType::Error, "{params}: {reply}");
        assert_eq!(reply["code"], "invalid_request", "{params}: {reply}");
    }
}

#[tokio::test]
async fn refuses_routing_not_ready_before_the_first_vault_listing() {
    let harness = fixture();
    harness.set_credentials(BrocaCredentials::default());
    let route = operator(&harness).await;
    let (ty, reply) = route.call(OP, &json!({})).await;
    assert_eq!(ty, FrameType::Error, "{reply}");
    assert_eq!(reply["code"], "routing_not_ready");
    assert_eq!(
        reply["detail"],
        json!({"retryable":true,"retry_after_ms":1000})
    );
}

#[tokio::test]
async fn agent_and_module_routes_are_refused() {
    let harness = fixture();
    let scoped_direct = harness
        .bind(json!({"kind":"direct"}), Some("example-project"))
        .await;
    let module = harness.bind(reserved("broca"), None).await;
    let unverified = harness.bind(json!({"kind":"unverified"}), None).await;
    for (name, route) in [
        ("agent-scoped direct", &scoped_direct),
        ("reserved module", &module),
        ("unverified", &unverified),
    ] {
        let (ty, reply) = route.call(OP, &json!({})).await;
        assert_eq!(ty, FrameType::Error, "{name}: {reply}");
        assert_eq!(reply["code"], "not_permitted", "{name}: {reply}");
    }
}

#[tokio::test]
async fn a_paired_app_through_connected_devices_is_admitted() {
    let harness = fixture();
    let (route, channel, epoch) = paired_app(&harness).await;
    let (ty, reply) = route.call(OP, &json!({})).await;
    assert_eq!(ty, FrameType::Response, "{reply}");
    assert_eq!(reply["result"], every_provider());
    crate::route_transport::clear_route_scope(channel, epoch);
}

#[test]
fn registered_as_a_query_declared_for_paired_apps_but_not_phones() {
    let operation = crate::served_operations()
        .into_iter()
        .find(|operation| operation.name == OP)
        .expect("route.account_choices in the manifest");
    assert_eq!(
        operation.kind,
        subc_protocol::manifest::ManagementOperationKind::Query
    );
    assert!(crate::handles(OP));
    assert!(super::claims_request(&json!({"method":OP,"params":{}})));
    let manifest = serde_json::to_value(crate::manifest(crate::DEFAULT_MODULE_ID)).unwrap();
    let declared = manifest["provider_declarations"]["callosum"]["phone_operations"]
        .as_array()
        .unwrap()
        .iter()
        .find(|operation| operation["name"] == OP)
        .expect("route.account_choices declared to Connected Devices");
    assert_eq!(declared["audience"], json!(["app"]));
}

/// Each recorded sample is the handler's reply byte for byte. Set
/// `UPDATE_ROUTE_ACCOUNT_CHOICES_VECTORS=1` to rewrite them in place, or to a
/// directory to write them there.
#[tokio::test]
async fn recorded_samples_match_the_handler() {
    use sha2::{Digest, Sha256};
    let harness = fixture();
    let operator = operator(&harness).await;
    let scoped_direct = harness
        .bind(json!({"kind":"direct"}), Some("example-project"))
        .await;
    let (app, channel, epoch) = paired_app(&harness).await;
    let warming = Harness::new("account-choices-warming");
    warming.set_credentials(BrocaCredentials::default());
    let warming_route = warming.bind(json!({"kind":"direct"}), None).await;

    let directory = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../test-vectors/route-account-choices-v1");
    let output = std::env::var_os(SAMPLES_ENV).map(|path| {
        if path == "1" {
            directory.clone()
        } else {
            std::path::PathBuf::from(path)
        }
    });
    if let Some(output) = &output {
        std::fs::create_dir_all(output).unwrap();
    }
    let cases: [(&str, &Route, Value, &str); 8] = [
        ("every-provider.json", &operator, json!({}), "reply"),
        (
            "provider-filter.json",
            &operator,
            json!({"provider":"anthropic"}),
            "reply",
        ),
        (
            "gateway-account.json",
            &operator,
            json!({"provider":"anthropic-gw-example"}),
            "reply",
        ),
        (
            "unknown-provider.json",
            &operator,
            json!({"provider":"example-missing"}),
            "reply",
        ),
        (
            "unknown-member.json",
            &operator,
            json!({"provider":"openai","order":["acct-openai-workspace"]}),
            "refusal",
        ),
        ("not-ready.json", &warming_route, json!({}), "refusal"),
        (
            "agent-scoped-refused.json",
            &scoped_direct,
            json!({}),
            "refusal",
        ),
        ("paired-app.json", &app, json!({}), "reply"),
    ];
    let mut sums = String::new();
    for (name, route, params, outcome) in cases {
        let (ty, bytes) = route.call_raw(OP, &params).await;
        let body: Value = serde_json::from_slice(&bytes).unwrap();
        let expected_ty = if outcome == "reply" {
            FrameType::Response
        } else {
            FrameType::Error
        };
        assert_eq!(ty, expected_ty, "{name}: {body}");
        let mut pair = serde_json::Map::new();
        pair.insert("request".into(), json!({"method":OP,"params":params}));
        pair.insert(outcome.into(), body);
        let mut sample = serde_json::to_vec(&pair).unwrap();
        sample.push(b'\n');
        if let Some(output) = &output {
            std::fs::write(output.join(name), &sample).unwrap();
        } else {
            assert_eq!(
                String::from_utf8(std::fs::read(directory.join(name)).unwrap()).unwrap(),
                String::from_utf8(sample.clone()).unwrap(),
                "{name} no longer matches the handler; see the README to re-record"
            );
        }
        sums.push_str(&format!("{:x}  {name}\n", Sha256::digest(&sample)));
    }
    if let Some(output) = &output {
        std::fs::write(output.join("SHA256SUMS"), &sums).unwrap();
    } else {
        assert_eq!(
            std::fs::read_to_string(directory.join("SHA256SUMS")).unwrap(),
            sums
        );
    }
    crate::route_transport::clear_route_scope(channel, epoch);
}

/// The workspace seats of `listing()` with the vault's persons, if known.
fn seated_harness(person_one: Option<&str>, person_two: Option<&str>) -> Arc<Harness> {
    let mut rows = listing();
    for row in &mut rows {
        if row.id.starts_with("oauth:openai:seat-") {
            // Vault sign-in rows name the adapter that refreshes them.
            row.refresh_adapter = Some("openai".into());
        }
        match row.id.as_str() {
            "oauth:openai:seat-1" => row.person_id = person_one.map(str::to_owned),
            "oauth:openai:seat-2" => row.person_id = person_two.map(str::to_owned),
            _ => {}
        }
    }
    let mut credentials = BrocaCredentials::default();
    credentials.apply_listing(
        &ScopedCredentialListing {
            view: "account-choices-seated".into(),
            credentials: rows,
            ..Default::default()
        },
        crate::now_ms(),
    );
    let harness = Harness::new("account-choices-seats");
    harness.set_credentials(credentials);
    harness
}

async fn openai_accounts(harness: &Arc<Harness>) -> Value {
    let route = operator(harness).await;
    let (ty, reply) = route.call(OP, &json!({"provider": "openai"})).await;
    assert_eq!(ty, FrameType::Response, "{reply}");
    reply["result"]["providers"][0]["accounts"].clone()
}

#[tokio::test]
async fn split_workspace_seats_list_as_separate_accounts() {
    // Every seat names a distinct person: each is its own account, listed by
    // the id `accounts.order` takes for it.
    let harness = seated_harness(Some("person-one"), Some("person-two"));
    assert_eq!(
        openai_accounts(&harness).await,
        json!([
            {"account_id":"acct-openai-workspace:person-one","kind":"sign_in","sign_ins":[
                {"email":"seat-one@example.com","org_name":"Example Workspace","plan":"business"}
            ]},
            {"account_id":"acct-openai-workspace:person-two","kind":"sign_in","sign_ins":[
                {"email":"seat-two@example.com","org_name":"Example Workspace","plan":"business"}
            ]}
        ])
    );
}

#[tokio::test]
async fn a_workspace_with_an_unknown_seat_lists_as_one_account() {
    let harness = seated_harness(Some("person-one"), None);
    assert_eq!(
        openai_accounts(&harness).await,
        every_provider()["providers"][2]["accounts"]
    );
}
