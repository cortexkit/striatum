//! A kept decision answers later requests from its binding. The ledger is
//! history: it may have been pruned, or a restore may have left it out.

use striatum_store::SqliteRouteStateStore;

type Keep = fn(&SqliteRouteStateStore, &str);

/// What can have become of a decision before a request names it.
pub(super) const KEPT: [(&str, Keep); 3] = [
    ("complete", |_, _| ()),
    ("from-an-older-version", |store, id| {
        store.forget_decision_facts_for_test(id).unwrap();
    }),
    ("without-its-ledger-row", |store, id| {
        store.forget_ledger_row_for_test(id).unwrap();
    }),
];
