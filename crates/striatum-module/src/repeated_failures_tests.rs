use std::sync::atomic::{AtomicUsize, Ordering};

use super::*;

/// Counts the warnings logged on this thread while the guard lives.
pub(crate) fn count_warnings() -> (Arc<AtomicUsize>, tracing::subscriber::DefaultGuard) {
    struct Count(Arc<AtomicUsize>);
    impl tracing::Subscriber for Count {
        fn enabled(&self, metadata: &tracing::Metadata<'_>) -> bool {
            *metadata.level() == tracing::Level::WARN
        }
        fn new_span(&self, _: &tracing::span::Attributes<'_>) -> tracing::span::Id {
            tracing::span::Id::from_u64(1)
        }
        fn record(&self, _: &tracing::span::Id, _: &tracing::span::Record<'_>) {}
        fn record_follows_from(&self, _: &tracing::span::Id, _: &tracing::span::Id) {}
        fn event(&self, _: &tracing::Event<'_>) {
            self.0.fetch_add(1, Ordering::SeqCst);
        }
        fn enter(&self, _: &tracing::span::Id) {}
        fn exit(&self, _: &tracing::span::Id) {}
    }
    let count = Arc::new(AtomicUsize::new(0));
    let guard = tracing::subscriber::set_default(Count(Arc::clone(&count)));
    (count, guard)
}

#[test]
fn a_failure_is_new_once_until_the_job_works_again() {
    crate::take_operator_infos();
    let failures = RepeatedFailures::default();
    failures.worked("cleaning");
    assert!(
        crate::take_operator_infos().is_empty(),
        "nothing had failed"
    );

    assert!(failures.is_new("cleaning", &"disk full"));
    assert!(!failures.is_new("cleaning", &"disk full"));
    assert!(failures.is_new("cleaning", &"disk gone"), "another reason");
    assert!(!failures.is_new("cleaning", &"disk full"), "still known");
    assert!(failures.is_new("moving", &"disk full"), "another job");

    failures.worked("cleaning");
    failures.worked("cleaning");
    assert_eq!(
        crate::take_operator_infos(),
        ["[striatum] cleaning works again"]
    );
    assert!(failures.is_new("cleaning", &"disk full"));
    assert!(!failures.is_new("moving", &"disk full"));
}

#[test]
fn errors_that_differ_each_time_end_too() {
    let failures = RepeatedFailures::default();
    let logged = (0..1_000)
        .filter(|attempt| failures.is_new("cleaning", &format!("failed at row {attempt}")))
        .count();
    assert_eq!(logged, DIFFERENT_ERRORS);
}
