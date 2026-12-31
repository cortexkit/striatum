use cortexkit_role_routing::account::{parse_account_for_request_serving, AccountForRequest};
use cortexkit_role_routing::capabilities::ACCOUNT_FIRST_STEP;
use cortexkit_role_routing::errors::Refusal;
use serde::Serialize;
use serde_json::Value;

const MEMBERS: [&str; 3] = [
    "request_input_tokens",
    "expected_cache_read_tokens",
    "run_id",
];

#[derive(Clone, Debug, Serialize)]
pub(crate) struct FirstStep {
    pub(crate) request_input_tokens: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) expected_cache_read_tokens: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) run_id: Option<String>,
}

impl FirstStep {
    pub(super) fn from_request(request: &AccountForRequest) -> Option<Self> {
        Some(Self {
            request_input_tokens: request.request_input_tokens?,
            expected_cache_read_tokens: request.expected_cache_read_tokens,
            run_id: request.run_id.clone(),
        })
    }

    pub(super) fn parse_caller_bearing(
        params: &Value,
        groups: &[&str],
    ) -> Result<Option<Self>, Refusal> {
        if first_member(params).is_none() {
            return Ok(None);
        }
        // Keep the legacy parser for fields such as `caller`, but validate
        // first-step members with the parser for requests without `caller`.
        parse_account_for_request_serving(params, groups)
            .map(|request| Self::from_request(&request))
    }
}

fn first_member(params: &Value) -> Option<&'static str> {
    MEMBERS
        .into_iter()
        .find(|field| params.get(field).is_some())
}

pub(crate) fn refuse_with_other_key(params: &Value, groups: &[&str]) -> Result<(), Refusal> {
    if let Some(field) = first_member(params).filter(|_| {
        params
            .get("other_key")
            .is_some_and(|value| !value.is_null())
    }) {
        return Err(if groups.contains(&ACCOUNT_FIRST_STEP) {
            Refusal::invalid_request(
                "request_input_tokens",
                "other_key excludes first-step pricing",
            )
        } else {
            Refusal::invalid_request(field, "account_first_step is not declared")
        });
    }
    Ok(())
}

pub(crate) fn refuse_on_continuation(params: &Value, groups: &[&str]) -> Result<(), Refusal> {
    // A continuation already has its own required `run_id`, independently of pricing.
    let field = ["request_input_tokens", "expected_cache_read_tokens"]
        .into_iter()
        .find(|field| params.get(field).is_some());
    let Some(field) = field else {
        return Ok(());
    };
    refuse_with_other_key(params, groups)?;
    let (field, message) = if !groups.contains(&ACCOUNT_FIRST_STEP) {
        (field, "account_first_step is not declared")
    } else {
        (field, "first-step pricing is only valid on admit")
    };
    Err(Refusal::invalid_request(field, message))
}
