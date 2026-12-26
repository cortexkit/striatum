use super::{declaration, describe, BrocaCredentials, DescribeCache, Value, MODULE};
use sha2::{Digest, Sha256};

macro_rules! sample {
    ($name:literal, $sum:literal) => {{
        let bytes = include_bytes!(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/fixtures/thalamus-program-lists/",
            $name,
            ".json"
        ));
        assert_eq!(format!("{:x}", Sha256::digest(bytes)), $sum);
        ($name, serde_json::from_slice::<Value>(bytes).unwrap())
    }};
}

#[test]
fn thalamus_program_lists_preserve_other_harnesses_and_recover_after_install() {
    let mut credentials = BrocaCredentials::default();
    let hello = include_bytes!(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/fixtures/thalamus-routing-runner-serves-v3/all-harnesses.json"
    ));
    declaration(&mut credentials, serde_json::from_slice(hello).unwrap());
    let mut cache = DescribeCache::default();
    let cases = [
        sample!(
            "not-installed",
            "f9d32e167279bc2e037dd2240903159491eccf61602d4e5138e6faeadb35c3ad"
        ),
        sample!(
            "broken",
            "262a29aec7fa31dd32c22f7adcec17cec2dfe63f04b22fb34af776a7a3db2a1d"
        ),
        sample!(
            "not-allowed",
            "0386933c262241b282f5b7757062586237f9054052a2d51e44afa583ac7111ce"
        ),
        sample!(
            "empty-without-a-reason",
            "080344e535a3eec473d422d4da67e45a6d8d7c2e3e2ecd8b067488b7946d0fc1"
        ),
        sample!(
            "not-known-yet",
            "651e85a6470bc52dac91070129edd91412d16d482449817dabbb80727151fcea"
        ),
        sample!(
            "serves-without-program",
            "f6e39e748d2770573652851331a7897917f9bf916f39f291f8c07cabec9daa62"
        ),
        sample!(
            "serves-with-broken-program",
            "828d8824f37a678bda6690584265a6c3821c5094b3f54c1efb3504a5cb7950f5"
        ),
        sample!(
            "serves-with-program",
            "6ef7bf534645e33f6e2b8307fa85191e18653b861c4dc62a9b913f64e81f0dea"
        ),
    ];
    for (i, (file, raw)) in cases.into_iter().enumerate() {
        let now = 100 + i as i64;
        let reply = describe(raw.clone());
        assert!(
            cache.reply(MODULE, Some(&reply), &mut credentials, now),
            "{file}"
        );
        let serves = &credentials.runner_serves[MODULE];
        for (name, provider, expected) in [
            ("pi", "anthropic", false),
            ("opencode2", "openai", false),
            ("antigravity", "google-antigravity", i < 5),
            (
                "claude-code",
                "anthropic",
                i < 5 || file == "serves-with-program",
            ),
        ] {
            assert_eq!(
                serves.includes(Some(name), provider, "example-model", now),
                expected,
                "{file}: {name}"
            );
            assert_eq!(
                serves.absent_reason(name, now),
                raw["absent"][name].as_str(),
                "{file}: {name}"
            );
        }
        // Missing means the runner has not read the list yet, not an empty list.
        let declared = credentials.runner_declarations[MODULE].harnesses.as_deref();
        assert_eq!(
            serves.awaits_list(declared),
            file == "not-known-yet",
            "{file}"
        );
    }
}
