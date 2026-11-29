//! Test authorizers for pooled readers. The pool only allows installing a
//! callback before opening any readers, so test controls are shared separately.

use rusqlite::hooks::{AuthAction, AuthContext, Authorization, TransactionOperation};
use std::sync::{
    atomic::{AtomicBool, AtomicU64, Ordering},
    Arc, Mutex,
};

#[derive(Clone, Default)]
pub(super) struct HistoryReadWatch(Arc<WatchState>);

#[derive(Default)]
struct WatchState {
    enabled: AtomicBool,
    reads: Mutex<Option<Arc<AtomicU64>>>,
}

impl HistoryReadWatch {
    pub(super) fn set(&self, reads: Option<Arc<AtomicU64>>) {
        let enabled = reads.is_some();
        *self.0.reads.lock().unwrap() = reads;
        self.0.enabled.store(enabled, Ordering::Release);
    }

    pub(super) fn authorize(&self, context: AuthContext<'_>) -> Authorization {
        if !self.0.enabled.load(Ordering::Acquire) {
            return Authorization::Allow;
        }
        if let AuthAction::Read { table_name, .. } = context.action {
            if let Some(reads) = self.0.reads.lock().unwrap().as_ref() {
                if context.database_name == Some("archive")
                    || crate::history::TABLES
                        .lines()
                        .any(|name| name == table_name)
                {
                    reads.fetch_add(1, Ordering::Relaxed);
                    return Authorization::Deny;
                }
            }
        }
        Authorization::Allow
    }

    pub(super) fn install_on_pool(
        &self,
        store: &cortexkit_store::SqliteStore,
    ) -> Result<(), cortexkit_store::StoreError> {
        let watch = self.clone();
        store.set_reader_init(move |conn| {
            let watch = watch.clone();
            conn.authorizer(Some(move |context: AuthContext<'_>| {
                if matches!(
                    context.action,
                    AuthAction::Transaction {
                        operation: TransactionOperation::Rollback
                    }
                ) && DENY_ROLLBACK.get()
                {
                    return Authorization::Deny;
                }
                watch.authorize(context)
            }))
        })
    }
}

thread_local! {
    static DENY_ROLLBACK: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

impl crate::SqliteRouteStateStore {
    pub fn with_failed_reader_rollback_for_test(&self) -> crate::RouteStateResult<()> {
        DENY_ROLLBACK.set(true);
        struct Reset;
        impl Drop for Reset {
            fn drop(&mut self) {
                DENY_ROLLBACK.set(false);
            }
        }
        let _reset = Reset;
        self.with_reader_for_test(|_| Err(rusqlite::Error::InvalidQuery))
    }
}
