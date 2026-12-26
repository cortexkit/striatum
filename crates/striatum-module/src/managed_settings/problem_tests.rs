use super::*;

const FILE: &str = "/home/example/.config/cortexkit/striatum.jsonc";

#[test]
fn a_reason_names_the_setting_and_nothing_a_person_cannot_find() {
    for (raw, shown) in [
        (
            "invalid config in /home/example/.config/cortexkit/striatum.jsonc: catalog.poll_ms must be positive",
            "catalog.poll_ms must be positive",
        ),
        (
            "invalid routing config: unknown field `colour` at line 1 column 5123",
            "invalid routing config: unknown field `colour`",
        ),
        (
            "model_routing.demand_exponent must be positive",
            "demand_exponent must be positive",
        ),
        ("nothing at line one", "nothing at line one"),
    ] {
        let problem = Problem::rejected(Path::new(FILE), &[raw.into()]);
        assert_eq!(
            problem,
            Problem::Rejected {
                reason: shown.into(),
                file: "striatum.jsonc".into()
            }
        );
        for text in [
            problem.while_starting().note,
            problem.while_serving().note,
            problem.refusal(),
        ] {
            assert!(
                text.contains(shown) && text.contains("striatum.jsonc"),
                "{text}"
            );
            assert!(!text.contains("/home"), "{text}");
        }
    }
}

#[test]
fn a_problem_belongs_to_one_settings_file_until_settings_apply() {
    let scratch = cortexkit_test_support::ScratchDir::new("settings-problem");
    let (path, other) = (scratch.join("a.jsonc"), scratch.join("b.jsonc"));
    let withheld = Problem::Withheld {
        reason: "not approved yet".into(),
    };
    set_problem(&path, Some(withheld.clone()));
    assert_eq!(problem(&path), Some(withheld));
    assert_eq!(problem(&other), None);
    set_problem(&path, None);
    assert_eq!(problem(&path), None);
}
