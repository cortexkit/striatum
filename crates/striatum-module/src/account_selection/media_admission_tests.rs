use super::{super::admission::CandidateParams, Restriction};

fn candidates(keys: &[&str]) -> Restriction {
    Restriction {
        candidates: Some(
            keys.iter()
                .map(|key| CandidateParams {
                    account_id: format!("fixture-account-{key}"),
                    credential_id: key.to_string(),
                })
                .collect(),
        ),
        requested_account: None,
    }
}

#[test]
fn media_search_inheritance_matches_only_the_named_branch() {
    let original = candidates(&["a", "b", "c"]);
    let narrowed = original.clone().intersect(candidates(&["a", "b"]));
    let reopened: Restriction =
        serde_json::from_str(&serde_json::to_string(&narrowed).unwrap()).unwrap();
    for next in [
        Restriction {
            candidates: None,
            requested_account: None,
        },
        candidates(&["a", "b", "c"]),
    ] {
        let inherited = reopened.clone().intersect(next);
        assert!(inherited.allows("fixture-account-b", "b"));
        assert!(!inherited.allows("fixture-account-b", "c"));
        assert!(!inherited.allows("fixture-account-c", "c"));
    }
    assert!(original.allows("fixture-account-c", "c"));
}
