use cortexkit_causes::CauseList;
use cortexkit_doctor::CheckOutput;
use serde_json::Value;

use crate::doctor_tests::DoctorChecks;

#[test]
fn doctor_command_emits_only_active_causes_from_their_own_lists() {
    let checks = DoctorChecks::new();
    let cli = checks.cause_list_bytes();
    let routing = CauseList::parse(&cli).unwrap();
    assert_eq!(routing.owner, "striatum");
    assert_eq!(cli, routing.to_json().as_bytes());
    let doctor = cortexkit_doctor::causes::LIST.to_list();

    for running in [false, true] {
        let _store = running.then(|| checks.running_store());
        assert_eq!(checks.cause_list_bytes(), cli);
        for full in [false, true] {
            let bytes = checks.check(full, Some("causes/v1"));
            let raw: Value = serde_json::from_slice(&bytes).unwrap();
            let typed = CheckOutput::decode(&bytes).unwrap();
            let findings = raw["findings"].as_array().unwrap();
            assert_eq!(findings.len(), 2, "{raw}");
            assert_eq!(typed.findings().len(), findings.len());
            for (raw_finding, finding) in findings.iter().zip(typed.findings()) {
                let [entry] = raw_finding["causes"].as_array().unwrap().as_slice() else {
                    panic!("expected one cause: {raw_finding}");
                };
                let [cause] = finding.causes() else {
                    panic!("the doctor decoder did not preserve the cause: {raw_finding}");
                };
                assert_eq!(&serde_json::to_value(cause).unwrap(), entry);
                cause.check().unwrap();
                let list = match cause.module.as_deref() {
                    None => {
                        assert!(entry.get("started").is_none(), "{entry}");
                        &routing
                    }
                    Some("cortexkit-doctor") => &doctor,
                    owner => panic!("unexpected cause owner {owner:?}: {entry}"),
                };
                list.allows(cause).unwrap();
                assert!(list
                    .causes
                    .iter()
                    .any(|definition| { definition.code == cause.code && !definition.retired }));
            }
        }
    }
}
