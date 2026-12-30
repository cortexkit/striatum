use super::*;

impl ClassContext {
    pub(crate) fn for_project_comparison(&self) -> Self {
        let mut context = self.clone();
        context.isolate_payment_answers();
        context
    }

    pub(crate) fn select_without_payment(&mut self) {
        if !self.selection_nonpayable {
            self.selection_nonpayable = true;
            self.isolate_payment_answers();
        }
    }

    pub(crate) fn limit_selection_payments(
        &mut self,
        routes: &std::sync::Arc<striatum_core::RouteSet>,
    ) {
        if self.nonpayable_routes.is_none() && !routes.is_empty() {
            self.nonpayable_routes = Some(routes.clone());
            self.isolate_payment_answers();
        }
    }

    pub(super) fn selection_limits_payment(&self, provider: &str, model: &str) -> bool {
        self.selection_nonpayable
            || self.nonpayable_routes.as_ref().is_some_and(|routes| {
                routes.contains_capacity(CapacityId::from_parts(provider, model))
            })
    }

    pub(in crate::account_selection) fn selection_blocks_payment(
        &self,
        fact: &striatum_core::ModelFact,
    ) -> bool {
        self.selection_nonpayable
            || self
                .nonpayable_routes
                .as_ref()
                .is_some_and(|routes| routes.contains_exact(fact.route_id()))
    }

    /// Covered-only preflight reports payment separately from login failures.
    /// A paid-only route still has a login, even when the project cannot use it.
    pub(crate) fn static_credential_class(
        &self,
        fact: &striatum_core::ModelFact,
        priced: bool,
    ) -> RouteClass<'_> {
        let class = self.class(fact, priced);
        if self.restricted_selection && class.rows.is_empty() && self.selection_blocks_payment(fact)
        {
            self.indexed_class(fact, priced).reborrow(self)
        } else {
            class
        }
    }

    fn isolate_payment_answers(&mut self) {
        // The same credentials can serve the same models, but the permitted
        // roster has changed, so cached allocation answers no longer apply.
        self.shared_answers = None;
        self.indexes.answers.take();
        self.class_memo = Default::default();
    }

    pub(crate) fn select_has_covered_login(
        &self,
        fact: &striatum_core::ModelFact,
        priced: bool,
    ) -> bool {
        !self.nonpayable_class(fact, priced).rows.is_empty()
    }

    pub(super) fn may_reserve_selection_probe(
        &self,
        fact: &striatum_core::ModelFact,
        credential: &str,
    ) -> bool {
        !(self.selection_nonpayable
            || self
                .nonpayable_routes
                .as_ref()
                .is_some_and(|routes| routes.contains_exact(fact.route_id())))
            || self
                .nonpayable_class(fact, false)
                .rows
                .into_iter()
                .any(|row| row.id == credential && self.payable_bought_credit(row, fact).is_none())
    }

    /// Ask the allocator which login can take the work, without claiming it.
    /// A hold, refusal or login with unknown billing cannot authorize a paid route.
    pub(crate) fn selection_payment(
        &self,
        fact: &striatum_core::ModelFact,
        priced: bool,
        conversation: &str,
    ) -> Option<(bool, bool)> {
        let Outcome::Admit(admission) = self
            .probe(
                &fact.provider_id,
                &fact.model_id,
                priced,
                false,
                None,
                conversation,
            )
            .outcome
        else {
            return None;
        };
        let id = &admission.credential_id;
        let method = self.method(id);
        if method == "unknown" {
            return None;
        }
        let covered = self.subscription_covers(fact, id);
        let bought_credit = self
            .credentials
            .listed_credentials()
            .iter()
            .find(|row| row.id == *id)
            .and_then(|row| self.payable_bought_credit(row, fact));
        let pays = crate::routing_v1::budget::pays_for_use(
            Some(method),
            admission.uses_paid_credits || bought_credit.is_some_and(|credit| !credit.unread),
            || covered,
        );
        if !pays && bought_credit.is_some_and(|credit| credit.unread) {
            return None;
        }
        let uncovered_key = !covered && striatum_core::billing::is_api_metered_auth_method(method);
        Some((pays, uncovered_key))
    }
}
