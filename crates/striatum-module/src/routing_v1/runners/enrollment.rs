//! Catalog enrollment is discovery; each outbound open must attest the same spawn.

use std::collections::{BTreeMap, BTreeSet};

use serde_json::Value;
use subc_client_rs::{RouteOpenTarget, RouteOpenTargetKind};

use crate::{broca_credentials::BrocaCredentials, config_policy::RunnerPolicy};

#[derive(Debug)]
pub(crate) enum DescribeError {
    Call(subc_client_rs::CallError),
    TargetChangedNeverSent,
}

impl std::fmt::Display for DescribeError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Call(error) => error.fmt(f),
            Self::TargetChangedNeverSent => {
                f.write_str("runner target changed: never_sent, retryable after catalog refresh")
            }
        }
    }
}

pub(crate) async fn describe(
    consumer: &subc_client_rs::SubcConsumer,
    module: &str,
    identity: subc_protocol::BindIdentity,
    body: Vec<u8>,
    options: subc_client_rs::CallOptions,
    settings: &[RunnerPolicy],
    credentials: &crate::SharedBrocaCredentials,
) -> Result<Vec<u8>, DescribeError> {
    describe_with_identity(
        consumer,
        module,
        identity,
        body,
        options,
        settings,
        credentials,
    )
    .await
    .map(|reply| reply.bytes)
}

pub(super) struct DescribeReply {
    pub(super) bytes: Vec<u8>,
    pub(super) attested: Option<Identity>,
}

pub(super) async fn describe_with_identity(
    consumer: &subc_client_rs::SubcConsumer,
    module: &str,
    identity: subc_protocol::BindIdentity,
    body: Vec<u8>,
    options: subc_client_rs::CallOptions,
    settings: &[RunnerPolicy],
    credentials: &crate::SharedBrocaCredentials,
) -> Result<DescribeReply, DescribeError> {
    let expected = credentials
        .lock()
        .expect("credentials lock")
        .catalog_enrolled_runners
        .get(module)
        .cloned()
        .filter(|_| !settings.iter().any(|policy| policy.module == module));
    let Some(expected) = expected else {
        // Explicit settings keep the managed-call path, including its retry policy.
        return consumer
            .call(management_target(module), identity, body, options)
            .await
            .map(|bytes| DescribeReply {
                bytes,
                attested: None,
            })
            .map_err(DescribeError::Call);
    };
    let bytes = describe_attested(
        consumer,
        module,
        identity,
        body,
        options,
        &expected,
        Some(credentials),
    )
    .await?;
    Ok(DescribeReply {
        bytes,
        attested: Some(expected),
    })
}

fn management_target(module: &str) -> subc_protocol::RouteTarget {
    subc_protocol::RouteTarget::ManagementSurface {
        module_id: module.to_owned(),
    }
}

pub(super) async fn describe_attested(
    consumer: &subc_client_rs::SubcConsumer,
    module: &str,
    identity: subc_protocol::BindIdentity,
    body: Vec<u8>,
    options: subc_client_rs::CallOptions,
    expected: &Identity,
    discovery: Option<&crate::SharedBrocaCredentials>,
) -> Result<Vec<u8>, DescribeError> {
    let handle = consumer
        .open_route(management_target(module), identity, options.clone())
        .await
        .map_err(DescribeError::Call)?;
    if !expected.accepts(consumer.route_target(&handle).as_ref()) {
        if let Some(credentials) = discovery {
            if let Ok(credentials) = credentials.lock() {
                credentials.runner_catalog_wake.notify_one();
            }
            crate::warn_operator(format!("runner call refused: module={module:?} never_sent=true retryable=true target_attestation_mismatch"));
        }
        let _ = consumer.close_handle(&handle, Default::default()).await;
        return Err(DescribeError::TargetChangedNeverSent);
    }
    // A handle cannot reopen on another connection: no automatic retry may bypass
    // the target check when the daemon replaces the route or the module restarts.
    let reply = consumer
        .request(&handle, body, options)
        .await
        .map_err(DescribeError::Call);
    if discovery.is_none() {
        let _ = consumer.close_handle(&handle, Default::default()).await;
    }
    reply
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Identity {
    incarnation: Option<String>,
    spawn: Option<u64>,
}

impl Identity {
    pub(super) fn verified_entry(entry: &Value) -> Option<(&str, Self)> {
        if !super::verified_present_entry(entry) {
            return None;
        }
        Some((
            entry["module_id"].as_str()?,
            Self {
                incarnation: Some(entry["incarnation"].as_str()?.to_owned()),
                spawn: Some(entry["spawn"].as_u64()?),
            },
        ))
    }

    #[cfg(test)]
    pub(crate) fn fixture() -> Self {
        Self {
            incarnation: Some("fixture-incarnation".into()),
            spawn: Some(1),
        }
    }

    pub(super) fn accepts(&self, target: Option<&RouteOpenTarget>) -> bool {
        target.is_some_and(|target| {
            target.kind == RouteOpenTargetKind::Spawn
                && self.incarnation.as_ref() == Some(&target.incarnation)
                && self.spawn.is_some()
                && self.spawn == target.spawn
        })
    }
}

pub(crate) fn policies(
    settings: &[RunnerPolicy],
    credentials: &BrocaCredentials,
) -> Vec<RunnerPolicy> {
    policies_at(settings, credentials, crate::now_ms() as i64)
}

pub(super) fn policies_at(
    settings: &[RunnerPolicy],
    credentials: &BrocaCredentials,
    now: i64,
) -> Vec<RunnerPolicy> {
    let mut policies = enrolled(settings, credentials);
    policies.retain(|policy| declaration_available_at(&policy.module, credentials, now));
    policies
}

/// A project may name an enrolled module even when its declaration is
/// unavailable for selection.
pub(crate) fn enrolled(
    settings: &[RunnerPolicy],
    credentials: &BrocaCredentials,
) -> Vec<RunnerPolicy> {
    let mut policies = settings.to_vec();
    for module in credentials.catalog_enrolled_runners.keys() {
        if !settings.iter().any(|policy| policy.module == *module) {
            // Routing gives runners no secrets. The vault decides which modules
            // can read a login, independently of routing enrollment.
            policies.push(RunnerPolicy {
                module: module.clone(),
                harness: None,
                routes: None,
                tool_capabilities: Vec::new(),
                via_vault: false,
            });
        }
    }
    policies
}

/// Whether `module` is a runner by the settings, or by a verified declaration
/// that routing has read since it started. A runner stays known while its
/// declaration is missing, for example during its own restart, and stops being
/// one when it runs without declaring the role.
pub(crate) fn known(
    module: &str,
    settings: &[RunnerPolicy],
    credentials: &BrocaCredentials,
) -> bool {
    settings.iter().any(|policy| policy.module == module)
        || (!credentials.modules_without_runner.contains(module)
            && (credentials.catalog_enrolled_runners.contains_key(module)
                || credentials.runner_declarations_seen.contains(module)))
}

/// The running modules that declare no runner role. A module that is starting
/// has sent no declaration yet, and an unreadable one says nothing either way.
pub(super) fn without_runner(modules: &Value) -> BTreeSet<String> {
    modules
        .as_array()
        .into_iter()
        .flatten()
        .filter(|entry| {
            // Older daemons list only running modules and omit the state.
            entry.get("state").is_none_or(|state| state == "running")
                && entry["role_declarations"]
                    .get(cortexkit_role_routing::ROLE_DECLARATIONS_KEY)
                    .is_none_or(|slot| {
                        slot.is_object() && slot.get("runner").is_none_or(Value::is_null)
                    })
        })
        .filter_map(|entry| entry["module_id"].as_str().map(str::to_owned))
        .collect()
}

pub(super) fn declaration_available_at(
    module: &str,
    credentials: &BrocaCredentials,
    now: i64,
) -> bool {
    !credentials.runner_declarations_seen.contains(module)
        || (credentials.runner_declarations.contains_key(module)
            && (!credentials.runner_retained_declarations.contains(module)
                || super::describe_cache::fresh_observation(credentials, module, now)))
}

pub(super) fn replace_catalog(modules: &Value, credentials: &mut BrocaCredentials) {
    credentials.catalog_enrolled_runners = modules
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(|entry| {
            let module = entry["module_id"].as_str()?;
            (super::verified_present_entry(entry)
                && credentials.runner_declarations.contains_key(module))
            .then(|| {
                (
                    module.to_owned(),
                    Identity {
                        incarnation: entry["incarnation"].as_str().map(str::to_owned),
                        spawn: entry["spawn"].as_u64(),
                    },
                )
            })
        })
        .collect::<BTreeMap<_, _>>();
}
