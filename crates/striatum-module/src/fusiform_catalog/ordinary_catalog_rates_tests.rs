use super::{check, decode_plane_get, Case, PlaneReply};
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;

const GOLDEN: &[u8] = include_bytes!("../../fixtures/fusiform-74103148/served-payloads.json");

#[test]
fn ordinary_catalog_rate_golden_decodes_every_catalog_get_exchange() {
    assert_eq!(
        format!("{:x}", Sha256::digest(GOLDEN)),
        "6c528dfd5fc09aab94eadabd443e4cd41b700c4b1640cd0be813d1f3ae05b1a3"
    );
    let cases: BTreeMap<String, Case<'_>> = serde_json::from_slice(GOLDEN).unwrap();
    let mut checked = 0;
    let mut refused = Vec::new();
    let mut failures = Vec::new();
    for (name, case) in &cases {
        for (index, (request, reply)) in case.exchanges(name).into_iter().enumerate() {
            if request["name"] != "catalog.get" {
                continue;
            }
            checked += 1;
            let bytes = reply.get().as_bytes();
            let arguments = &request["arguments"];
            let result = if arguments["auth_method"].is_string() {
                match decode_plane_get(bytes) {
                    Ok(PlaneReply::Served(page)) if case.error.is_none() => {
                        if arguments["provider_id"] == page.plane.provider_id
                            && arguments["auth_method"] == page.plane.auth_method
                        {
                            Ok(())
                        } else {
                            Err("Fusiform replied on a different billing plane".to_owned())
                        }
                    }
                    Ok(PlaneReply::Refused { code, message }) if case.error.is_some() => {
                        refused.push((name.as_str(), code, message));
                        Ok(())
                    }
                    Ok(other) => Err(format!("wrong plane reply variant: {other:?}")),
                    Err(error) => Err(error.to_string()),
                }
            } else {
                check(request, bytes, case.error.is_some())
            };
            if let Err(error) = result {
                failures.push(format!("{name} (exchange {}): {error}", index + 1));
            }
        }
    }
    assert!(failures.is_empty(), "{}", failures.join("\n"));
    assert_eq!(checked, 161);
    assert_eq!(
        refused
            .iter()
            .map(|(name, code, message)| (*name, code.as_str(), message.as_str()))
            .collect::<Vec<_>>(),
        [
            (
                "refused — historical plane",
                "no_coverage",
                "billing plane views are current-only: auth_method cannot be used with at_ms",
            ),
            (
                "refused — missing provider",
                "bad_request",
                "auth_method requires provider_id",
            ),
            (
                "refused — undeclared google antigravity",
                "no_coverage",
                "no billing plane declared for (google, antigravity); only an apikey read is served the API price card without one",
            ),
            (
                "refused — undeclared openai oauth",
                "no_coverage",
                "no billing plane declared for (openai, oauth); only an apikey read is served the API price card without one",
            ),
            (
                "refused — unknown auth",
                "bad_request",
                "unknown auth_method \"bogus\"; expected apikey, chatgpt, oauth, antigravity or gateway",
            ),
        ]
    );
}
