use super::*;

/// A comparison runs the real request and stops at the choice, unlike a
/// what-if query which can substitute a demand or an account snapshot.
#[derive(Clone, Copy)]
pub(super) enum Purpose<'a, 'view> {
    Live,
    Preview(&'a Evaluation<'view>),
    Compare,
    PinTrial { compare: bool },
}

#[derive(Clone, Copy)]
pub(super) struct Run<'a, 'view> {
    pub(super) providers: project::Providers<'a>,
    pub(super) purpose: Purpose<'a, 'view>,
    pub(super) nonpayable: bool,
    pub(super) nonpayable_routes: Option<&'a std::sync::Arc<RouteSet>>,
    pub(super) pins: Pins,
    pub(super) named_payment: Option<(&'a RouteId, Basis)>,
    pub(super) panel_payment: super::panel::PaymentCheck<'a>,
    pub(super) panel_probes: Option<&'a super::super::decision_probes::Unpublished<'a>>,
    account_snapshot: Option<&'a std::sync::Arc<crate::account_state::AccountState>>,
}

impl<'a, 'view> Run<'a, 'view> {
    pub(super) fn live(providers: project::Providers<'a>) -> Self {
        Self {
            providers,
            purpose: Purpose::Live,
            nonpayable: false,
            nonpayable_routes: None,
            pins: Pins::Normal,
            named_payment: None,
            panel_payment: Default::default(),
            panel_probes: None,
            account_snapshot: None,
        }
    }

    pub(super) fn preview(view: &'a Evaluation<'view>) -> Self {
        Self {
            providers: Default::default(),
            purpose: Purpose::Preview(view),
            nonpayable: false,
            nonpayable_routes: None,
            pins: Pins::Normal,
            named_payment: None,
            panel_payment: Default::default(),
            panel_probes: None,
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
            nonpayable: false,
            nonpayable_routes: None,
            pins: Pins::Normal,
            named_payment: None,
            panel_payment: Default::default(),
            panel_probes: None,
            account_snapshot: Some(accounts),
        }
    }

    pub(super) fn pin_trial(
        providers: project::Providers<'a>,
        nonpayable: bool,
        compare: bool,
    ) -> Self {
        Self {
            purpose: Purpose::PinTrial { compare },
            nonpayable,
            ..Self::live(providers)
        }
    }

    pub(super) fn account_snapshot(self) -> Option<&'a crate::account_state::AccountState> {
        self.account_snapshot.map(std::sync::Arc::as_ref)
    }

    pub(super) fn compared_accounts(
        self,
    ) -> Option<std::sync::Arc<crate::account_state::AccountState>> {
        self.account_snapshot
            .filter(|_| self.is_comparison())
            .cloned()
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
        matches!(
            self.purpose,
            Purpose::Compare | Purpose::PinTrial { compare: true }
        )
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum Pins {
    Normal,
    Automatic,
}

impl Run<'_, '_> {
    pub(super) fn limits_payment(self) -> bool {
        self.nonpayable
            || self
                .nonpayable_routes
                .is_some_and(|routes| !routes.is_empty())
    }

    pub(super) fn blocks_payment(self, route: RouteId<&str>) -> bool {
        self.nonpayable
            || self
                .nonpayable_routes
                .is_some_and(|routes| routes.contains_exact(route))
    }

    pub(super) fn constrain(self, classes: &mut account_selection::ClassContext) {
        if self.nonpayable {
            classes.select_without_payment();
        } else if let Some(routes) = self.nonpayable_routes {
            classes.limit_selection_payments(routes);
        }
    }

    pub(super) fn can_run(
        self,
        registry: &super::super::runners::Registry,
        runner: &RunnerPolicy,
        route: RouteId<&str>,
        accounts_enabled: bool,
    ) -> bool {
        !self.blocks_payment(route)
            // The baseline does not promise that its runner follows a binding.
            // Keep its ordinary covered routes in the comparison.
            || matches!(self.panel_payment, super::panel::PaymentCheck::Baseline)
            || registry.get(runner).is_some_and(|runner| {
                runner.keyless(route) || (accounts_enabled && runner.follows_account_choice)
            })
    }
}

pub(super) struct Compared {
    pub(super) route: RouteId,
    pub(super) basis: Basis,
    pub(super) payment: Payment,
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(in crate::routing_v1) enum Payment {
    Nonpayable,
    Payable,
    ZeroRateKey,
    Unknown,
}

pub(super) enum Answer {
    Wire(Value),
    Panel { wire: Value, payment: Payment },
    Compared(Compared),
}

impl Answer {
    pub(super) fn wire(self) -> Value {
        match self {
            Self::Wire(value) | Self::Panel { wire: value, .. } => value,
            Self::Compared(_) => unreachable!("a comparison is never returned on the wire"),
        }
    }
}
