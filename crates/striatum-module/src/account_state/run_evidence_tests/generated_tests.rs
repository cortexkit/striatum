use super::*;

const FIRST: &str = "fixture-refused-admission";
const LATER: &str = "fixture-restarted-run";

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Step {
    Report,
    Repeat,
    Late,
    Marker(bool),
    Close,
    StartAgain,
    CloseAgain,
    PruneOne,
}

impl Step {
    fn ready(self, done: &[Self]) -> bool {
        use Step::*;
        match self {
            Report | Marker(_) => true,
            Repeat => done.contains(&Report),
            Close => done.contains(&Report),
            Late | StartAgain => done.contains(&Close),
            CloseAgain => done.contains(&StartAgain),
            PruneOne => [Marker(true), Marker(false), CloseAgain]
                .iter()
                .all(|step| done.contains(step)),
        }
    }

    fn apply(self, tx: &mut AccountCommand<'_>) -> RouteStateResult<()> {
        use Step::*;
        match self {
            Report | Repeat | Late => bound_report(
                tx,
                match self {
                    Report => "reported",
                    Repeat => "repeated",
                    _ => "late",
                },
                FIRST,
                "credential_refused",
                json!({"provider_code":"billing_exhausted","credential_id":KEY}),
                "[]",
                true,
            )?,
            Marker(block_written) => answer(
                tx,
                if block_written { "blocked" } else { "no-block" },
                FIRST,
                KEY,
                "billing_exhausted",
                "hold",
                Some(block_written),
            )?,
            Close => assert!(tx.mark_admission_finished(PRINCIPAL, FIRST, NOW + 2)?),
            StartAgain => {
                assert!(tx.mark_admission_started(PRINCIPAL, LATER, Some(RUN), NOW + 3, false)?);
            }
            CloseAgain => assert!(tx.mark_admission_finished(PRINCIPAL, LATER, NOW + 4)?),
            PruneOne => unreachable!("pruning plans are built before entering the writer"),
        }
        Ok(())
    }
}

#[test]
fn generated_billing_evidence_matches_fresh_load_after_each_step() {
    use Step::*;

    let scratch = ScratchDir::new("generated-run-evidence");
    for seed in 1..=16 {
        let desc = striatum_store::dev_descriptor(
            "run-evidence",
            scratch.path().join(format!("db-{seed}")).to_string_lossy(),
        );
        let store = SqliteRouteStateStore::open(&desc).unwrap();
        write(&store, true, |tx| {
            open_admission(tx, PRINCIPAL, FIRST, KEY, Some(RUN))?;
            open_admission(tx, PRINCIPAL, LATER, KEY, None)
        })
        .unwrap();
        let mut rng = admission_tests::Rng(seed);
        let mut remaining = vec![
            Report,
            Repeat,
            Late,
            Marker(true),
            Marker(false),
            Close,
            StartAgain,
            CloseAgain,
            PruneOne,
        ];
        let mut done = Vec::new();
        while !remaining.is_empty() {
            let ready: Vec<_> = remaining
                .iter()
                .enumerate()
                .filter_map(|(index, step)| step.ready(&done).then_some(index))
                .collect();
            let step = remaining.swap_remove(ready[rng.below(ready.len() as u64) as usize]);
            done.push(step);
            if step == PruneOne {
                assert_eq!(
                    writer::prune_account_continuations(&store, NOW + 86_400_000, 1).unwrap(),
                    1
                );
                let live = snapshot(&store).unwrap();
                assert!(live
                    .run_evidence
                    .billing_exclusions(PRINCIPAL, RUN)
                    .contains(KEY));
                assert!(live
                    .run_evidence
                    .billing_block_written(PRINCIPAL, RUN, Some(FIRST), KEY));
            } else {
                write(&store, true, move |tx| step.apply(tx)).unwrap();
            }
            let loaded = store.account_read(AccountState::load).unwrap();
            let live = snapshot(&store).unwrap();
            assert_eq!(
                live.run_evidence, loaded.run_evidence,
                "seed {seed}: {done:?}"
            );
            assert_eq!(
                live.dormant_run_evidence, loaded.dormant_run_evidence,
                "seed {seed}: {done:?}"
            );
        }
    }
}
