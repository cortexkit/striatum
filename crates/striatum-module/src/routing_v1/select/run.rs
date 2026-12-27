use super::*;

/// A comparison runs the real request and stops at the choice, unlike a
/// what-if query which can substitute a demand or an account snapshot.
#[derive(Clone, Copy)]
pub(super) enum Purpose<'a, 'view> {
    Live,
    Preview(&'a Evaluation<'view>),
    Compare,
}

#[derive(Clone, Copy)]
pub(super) struct Run<'a, 'view> {
    pub(super) providers: project::Providers<'a>,
    pub(super) purpose: Purpose<'a, 'view>,
    account_snapshot: Option<&'a std::sync::Arc<crate::account_state::AccountState>>,
}

impl<'a, 'view> Run<'a, 'view> {
    pub(super) fn live(providers: project::Providers<'a>) -> Self {
        Self {
            providers,
            purpose: Purpose::Live,
            account_snapshot: None,
        }
    }

    pub(super) fn preview(view: &'a Evaluation<'view>) -> Self {
        Self {
            providers: Default::default(),
            purpose: Purpose::Preview(view),
            account_snapshot: Some(&view.accounts.initial),
        }
    }

    pub(super) fn compare(
        providers: project::Providers<'a>,
        accounts: &'a std::sync::Arc<crate::account_state::AccountState>,
    ) -> Self {
        Self {
            providers,
            purpose: Purpose::Compare,
            account_snapshot: Some(accounts),
        }
    }

    pub(super) fn account_snapshot(self) -> Option<&'a crate::account_state::AccountState> {
        self.account_snapshot.map(std::sync::Arc::as_ref)
    }

    pub(super) fn comparison_state(
        self,
        now_ms: i64,
    ) -> Option<crate::account_state::Published<'a>> {
        self.account_snapshot
            .filter(|_| self.is_comparison())
            .map(|state| crate::account_state::Published::State {
                state: state.clone(),
                now_ms,
            })
    }

    pub(super) fn evaluation(self) -> Option<&'a Evaluation<'view>> {
        match self.purpose {
            Purpose::Preview(view) => Some(view),
            _ => None,
        }
    }

    pub(super) fn is_live(self) -> bool {
        matches!(self.purpose, Purpose::Live)
    }

    pub(super) fn is_comparison(self) -> bool {
        matches!(self.purpose, Purpose::Compare)
    }
}

pub(super) enum Answer {
    Wire(Value),
    Compared(RouteId),
}

impl Answer {
    pub(super) fn wire(self) -> Value {
        match self {
            Self::Wire(value) => value,
            Self::Compared(_) => unreachable!("a comparison is never returned on the wire"),
        }
    }
}
