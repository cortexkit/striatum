use cortexkit_role_routing::errors::Refusal;
use serde_json::Value;

use super::choice_digest::{self, AmountForm, Identity, Operation, PriceWindow, Scope};
use super::{estimate::Quote, Key, Proposal};

#[derive(Clone)]
pub(super) struct PaidTerms {
    proposal: Proposal,
    quote: Quote,
    window: PriceWindow,
    agent: Option<String>,
    project: Option<String>,
    lookup_omits: bool,
    placement_run: bool,
}

impl std::fmt::Debug for PaidTerms {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.debug_struct("PaidTerms").finish_non_exhaustive()
    }
}

impl PaidTerms {
    pub(super) fn new(
        proposal: &Proposal,
        quote: Quote,
        at_ms: u64,
        scope: Scope<'_>,
        lookup_omits: bool,
    ) -> Self {
        Self {
            proposal: proposal.clone(),
            quote,
            window: PriceWindow::at(proposal, at_ms),
            agent: scope.agent.map(str::to_owned),
            project: scope.project.map(str::to_owned),
            lookup_omits: lookup_omits && quote.estimate.nanos.is_none(),
            placement_run: false,
        }
    }

    pub(super) fn with_placement_run(mut self, named: bool) -> Self {
        self.placement_run = named;
        self
    }

    pub(super) fn refusal(
        &self,
        original: &Key,
        params: &Value,
        selection: Option<&str>,
        lookup: bool,
        unpriced: bool,
        retry_after_ms: Option<i64>,
    ) -> Option<Refusal> {
        let omitted = if lookup { self.lookup_omits } else { unpriced };
        let choice = self.choice(original, params, selection, omitted)?;
        Some(super::super::spending_choice::unsettled(
            retry_after_ms,
            choice,
        ))
    }

    pub(super) fn choice(
        &self,
        original: &Key,
        params: &Value,
        selection: Option<&str>,
        omitted: bool,
    ) -> Option<cortexkit_role_routing::errors::SpendingChoice> {
        let form = if omitted {
            AmountForm::Omitted
        } else if self.quote.estimate.nanos.is_none() {
            AmountForm::StandIn
        } else {
            AmountForm::Quoted
        };
        Some(choice_digest::choice(
            Identity {
                principal: &original.0,
                admission: &original.1,
                operation: operation(params, &original.1, selection)?,
            },
            Scope {
                agent: self.agent.as_deref(),
                project: self.project.as_deref(),
            },
            &self.proposal,
            self.quote,
            form,
            &self.window,
            self.placement_run,
        ))
    }

    pub(super) fn lookup_omits(&self) -> bool {
        self.lookup_omits
    }

    pub(super) fn keep_lookup_form(&mut self, omitted: bool) {
        self.lookup_omits = omitted;
    }
}

fn operation<'a>(
    params: &'a Value,
    run: &'a str,
    selection: Option<&'a str>,
) -> Option<Operation<'a>> {
    if let Some(selection) = selection {
        return Some(Operation::Continue { run, selection });
    }
    match params["mode"].as_str() {
        Some("renew" | "reassign") => {
            let pin = &params["expected_pin"];
            let pin = (pin["id"].as_str()?, pin["generation"].as_u64()?);
            if params["mode"] == "renew" {
                Some(Operation::Renew { pin })
            } else {
                Some(Operation::Reassign { pin })
            }
        }
        _ => Some(Operation::Admit {
            fork_of: params["fork_of"]["admission_id"].as_str(),
        }),
    }
}
