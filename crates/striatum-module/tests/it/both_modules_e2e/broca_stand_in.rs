//! A stand-in for Broca, the module that runs the models routing picks.
//!
//! Routing picks a model only when a runner says that it serves it, and it
//! believes only runners that the service started itself. So this stand-in
//! can't register from the test like the others. The service starts this test
//! program again, with only [`serves_as_broca`] in it.

use std::collections::BTreeMap;
use std::path::Path;

use serde_json::{json, Value};
use subc_client_rs::{async_trait, HandlerOutcome, ModuleHandler, RequestCtx};
use subc_protocol::manifest::{
    Concurrency, ManagementOperation, ManagementOperationKind, ModuleManifest, ProviderRole,
    TrustTier,
};

#[path = "../../../src/test_exe/tests.rs"]
mod test_exe;

pub(super) const MODULE: &str = "broca";
const CONNECTION_FILE: &str = "STRIATUM_TEST_BROCA_CONNECTION_FILE";

/// The entry for the service's settings. The service adds `--subc <file>` to
/// the arguments, which a test program doesn't take, so a shell turns it into
/// an environment variable.
pub(super) fn settings() -> Value {
    let script = format!(
        "{CONNECTION_FILE}=\"$2\"; export {CONNECTION_FILE}; exec \"$STAND_IN\" --exact \
         both_modules_e2e::broca_stand_in::serves_as_broca --ignored --nocapture"
    );
    json!({
        "program": "/bin/sh",
        "args": ["-c", script, MODULE],
        "env": {"STAND_IN": test_exe::current_test_exe().unwrap()},
    })
}

struct Broca;

#[async_trait]
impl ModuleHandler for Broca {
    async fn handle(&self, _ctx: RequestCtx, body: Vec<u8>) -> HandlerOutcome {
        let request: Value = serde_json::from_slice(&body).unwrap();
        if request["method"] != "role.describe" {
            return HandlerOutcome::Error {
                code: "unknown_method".into(),
                message: format!("the stand-in Broca does not serve {}", request["method"]),
            };
        }
        // Broca's own recorded answers.
        let recorded = if request["params"]["serves"] == true {
            include_str!("../../../fixtures/broca-one-harness-1203/role-describe-serves.json")
        } else {
            include_str!("../../../fixtures/broca-one-harness-1203/role-describe.json")
        };
        HandlerOutcome::Response(format!(r#"{{"result":{recorded}}}"#).into_bytes())
    }
}

#[tokio::test]
#[ignore = "not a test: the service starts it as the stand-in Broca"]
async fn serves_as_broca() {
    // A run of all ignored tests gets here, too, and there is nothing to do.
    let Some(connection_file) = std::env::var_os(CONNECTION_FILE) else {
        return;
    };
    let slot = serde_json::from_str(include_str!(
        "../../../fixtures/broca-one-harness-1203/hello-routing-slot.json"
    ))
    .unwrap();
    let manifest = ModuleManifest::builder(MODULE, "0.0.0")
        .trust_tier(Some(TrustTier::FirstParty))
        .protocol_ver(subc_protocol::PROTOCOL_VERSION)
        .role_declarations(BTreeMap::from([("routing/v1".to_owned(), slot)]))
        .provides(vec![ProviderRole::ManagementSurface {
            concurrency: Concurrency::ModuleManaged,
            operations: vec![ManagementOperation {
                name: "role.describe".into(),
                kind: ManagementOperationKind::Query,
                description: None,
            }],
            config_schema: json!({"type":"object"}),
            observability: Vec::new(),
            identity_scope: Vec::new(),
        }])
        .build();
    subc_client_rs::serve_with(Path::new(&connection_file), manifest, Broca)
        .await
        .expect("serve the stand-in Broca");
}
