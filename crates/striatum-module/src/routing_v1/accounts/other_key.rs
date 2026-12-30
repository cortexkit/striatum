use super::{AccountCaller, AccountForRequest, AdmissionError, Caller, Deps, Refusal, Value};
use crate::account_selection::{
    admission::AccountForParams, call_log::AccountCall, other_key::Source,
};
use crate::routing_v1::budget::{key_search, Pass};

pub(super) const GROUP: &str = "account_for_other_key";

pub(super) fn enabled(params: &Value, caller: &Caller, deps: &Deps<'_>) -> bool {
    params.get("other_key").is_some()
        && caller
            .attested_module()
            .is_some_and(|module| !crate::routing_v1::consumers::is_media_provider(module))
        && key_search::enabled(deps.broca_credentials)
}

pub(super) fn bind_source(
    deps: &Deps<'_>,
    authority: &AccountCaller<'_>,
    request: &AccountForRequest,
    parsed: &AccountForParams,
    call: &AccountCall,
    pass: Option<&Pass>,
) -> Result<(), Refusal> {
    let allocation = pass.and_then(Pass::search_allocation).ok_or_else(|| {
        super::account_unavailable("Routing cannot check spending for the alternate key.")
    })?;
    let link = request.other_key.as_ref().expect("validated other_key");
    let original = authority.admission_key(&link.admission_id);
    let principal = authority.principal.clone();
    let limited = link.limited_keys.clone();
    let parsed = parsed.clone();
    let call = call.clone();
    let source = crate::account_writer::execute_with_error(
        deps.store,
        striatum_store::AccountCommandKind::Admit,
        move |tx| {
            crate::account_selection::other_key::running_source(
                tx, &principal, &original, &limited, &parsed, &call,
            )
            .map_err(AdmissionError::Store)
        },
    )
    .map_err(|error| match error {
        AdmissionError::Store(error) => super::store_unavailable(error),
        _ => unreachable!("source lookup does not allocate or refuse"),
    })?;
    if let Some(saved) = allocation.source() {
        // A saved ask binds its terms, not permission to keep spending after
        // the source ends or changes. Exact recorded grants replay before here.
        if !matches!(&source, Source::Valid(current) if current == saved) {
            allocation.reject_source();
            return Err(key_search::no_other_key(false));
        }
        return allocation.closed_refusal().map_or(Ok(()), Err);
    }
    match source {
        Source::Valid(source) => allocation.bind_source(source),
        Source::Missing => return Err(key_search::no_other_key(false)),
        Source::Invalid => {
            return Err(Refusal::invalid_request(
                "other_key.admission_id",
                "Name a running admission for the same conversation, route and spending scope.",
            ))
        }
        Source::CredentialNotLimited => return Err(Refusal::invalid_request(
            "other_key.limited_keys",
            "Send 1 to 64 distinct credential IDs including the original admission's credential.",
        )),
    }
    Ok(())
}
