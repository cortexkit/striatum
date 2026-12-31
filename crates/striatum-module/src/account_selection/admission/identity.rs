use super::*;

/// Hash only admission identity, using a typed struct's fixed-order JSON encoding.
/// Each accepted request field is classified here:
/// - `provider`: in; selects the provider (normalized like selection).
/// - `model`: in; selects the model and its family.
/// - `affinity_model`: in; selects the affinity family, defaulting to `model`.
/// - `conversation_key`: in; selects the conversation's affinity.
/// - `caller.runner`: in as caller kind; Broca and plugins have different pin rules.
/// - `caller.harness`: out; descriptive runner metadata, not admission identity.
/// - `admission_id`: out; already the lookup key, namespaced by principal.
/// - `mode`: in; distinguishes admission, renewal and reassignment.
/// - `expected_pin`: in; identifies the pin/generation being renewed or reassigned.
/// - `initial_input_bytes`: out; advisory demand estimate may change on retry.
/// - `initial_input_estimated`: out; describes that advisory estimate.
/// - `model_decision_id`: out; provenance of model choice, not the chosen model.
/// - `cost`: in only when the request itself supplied a restriction.
/// - `candidates` (including `view_digest`, `accounts`, `account_id` and
///   `credential_id`): out; the runner's vault/roster view may change on retry.
/// - `requested_account` (`account_id`, `credential_id`): in as the effective
///   account reference; an explicit operator override changes the admission.
/// - `preferred_existing_account` (`account_id`, `credential_id`): in as the
///   effective reference; importing a local pin changes the requested affinity.
/// - `hold_wait_max_s`: out; advisory wait budget, not admission identity.
/// - `pool`: in when present; it decides which pool blocks apply. A body
///   without it hashes exactly as it did before the member existed.
/// - `service_tier`: in when present; changing the requested service tier is a
///   different admission. Omission preserves existing fingerprints.
/// - `warm_credential`: in when present; changing the first-admission hint
///   changes identity, while omission preserves existing fingerprints.
/// - The first-step members: in when present; replay must use the same price inputs and run.
/// Unknown fields are ignored by parsing, so quota hints, digests and timestamps
/// outside this schema cannot change identity either.
///
/// Replay returns the stored decision even if its account vanished from the new
/// candidates. The runner's credential read handles it like any revoked credential.
/// This encoding was introduced before production enabled account serving
/// (`account_selection.enabled`). With that flag off, handlers refuse admissions;
/// the former shadow mode recorded hypothetical decisions but created no admission rows.
/// Thus production has no whole-request fingerprints to migrate. This relies on
/// serving never having been enabled, not on the 60 s reservation start window:
/// expired admission rows remain stored and would still use their old hash.
///
/// Model names are hashed in small letters although they are compared exactly
/// everywhere else: stored fingerprints were made that way, and a repeated
/// request must still match its own. `is_same_request` tells models apart that
/// differ in nothing but that.
pub(in crate::account_selection) fn fingerprint(params: &AccountForParams) -> String {
    let hashed_name = |name: &str| name.trim().to_ascii_lowercase();
    #[derive(Serialize)]
    struct AdmissionIdentity<'a> {
        #[serde(skip_serializing_if = "Option::is_none")]
        fork_of: Option<&'a ForkParams>,
        provider: String,
        model: String,
        affinity_model: String,
        conversation_key: &'a str,
        caller: CallerKind,
        mode: RequestMode,
        expected_pin: &'a Option<PinRef>,
        requested_account: Option<AccountRef>,
        preferred_existing_account: Option<AccountRef>,
        #[serde(skip_serializing_if = "Option::is_none")]
        pool: Option<&'a str>,
        #[serde(skip_serializing_if = "Option::is_none")]
        parent_conversation_key: Option<&'a str>,
        #[serde(skip_serializing_if = "Option::is_none")]
        service_tier: Option<cortexkit_role_routing::service_tier::ServiceTier>,
        #[serde(skip_serializing_if = "Option::is_none")]
        warm_credential: Option<&'a str>,
        #[serde(skip_serializing_if = "std::ops::Not::not")]
        head_turn: bool,
        #[serde(skip_serializing_if = "Option::is_none")]
        cost: Option<Cost>,
        #[serde(skip_serializing_if = "Option::is_none")]
        first_step: Option<&'a FirstStep>,
    }
    let identity = AdmissionIdentity {
        fork_of: params.fork_of.as_ref(),
        provider: normalize(&params.provider),
        model: hashed_name(&params.model),
        affinity_model: hashed_name(params.affinity_model()),
        conversation_key: &params.conversation_key,
        caller: params.caller_kind(),
        mode: params.mode,
        expected_pin: &params.expected_pin,
        requested_account: params
            .requested_account
            .as_ref()
            .and_then(AccountRefParams::to_ref),
        preferred_existing_account: params
            .preferred_existing_account
            .as_ref()
            .and_then(AccountRefParams::to_ref),
        pool: params.pool.as_deref(),
        parent_conversation_key: params.parent_conversation_key.as_deref(),
        service_tier: params.service_tier,
        warm_credential: params.warm_credential.as_deref(),
        head_turn: params.head_turn,
        cost: params.explicit_cost,
        first_step: params.first_step.as_ref(),
    };
    let encoded = serde_json::to_vec(&identity).expect("admission identity is serializable");
    hex(&Sha256::digest(&encoded))
}
